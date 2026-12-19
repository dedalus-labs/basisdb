//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The socket owns one snapshot and its pending writes. Spec 16 uses
//! optimistic validation for FOR UPDATE. A competing commit can proceed,
//! but any write based on an invalidated read will fail with 40001.

mod access;

use std::ops::ControlFlow;

use pgwire::api::results::{Response, Tag};
use pgwire::api::{ClientInfo, portal::Format};
use sqlparser::ast::{Expr, LockClause, LockType, SelectItem, Set, SetExpr, Statement};

use super::{Catalog, Kv, ServeError, response};
use crate::kv::Pinned;
use crate::rows::RowError;
use crate::session;
use crate::write::Batch;

#[derive(Default)]
pub(super) enum Transaction {
    #[default]
    Idle,
    Open {
        block: Block,
        batch: Batch,
        snapshot: Pinned,
        scope: Box<super::settings::Scope>,
    },
    Aborted,
}

/// A simple query message forms a transaction until its end or an
/// explicit boundary. BEGIN promotes it without losing preceding writes.
pub(super) enum Block {
    Message,
    Explicit,
}

impl Transaction {
    pub(super) async fn begin(&mut self, db: &impl Kv, block: Block) -> Result<(), ServeError> {
        match self {
            Self::Idle => {
                *self = Self::Open {
                    block,
                    batch: Batch::default(),
                    snapshot: db.snapshot().await?,
                    scope: Box::new(super::settings::Scope::begin()),
                }
            }
            Self::Open { block: mode @ Block::Message, .. } => *mode = block,
            Self::Open { .. } => return Err(ServeError::Nested),
            Self::Aborted => return Err(ServeError::Aborted),
        }
        Ok(())
    }

    pub(super) async fn run(
        &mut self,
        db: &(impl Catalog + Kv),
        client: &(impl ClientInfo + Sync),
        mut statement: Statement,
        format: &Format,
    ) -> Result<Response, ServeError> {
        match &statement {
            Statement::Rollback { chain: false, savepoint: None } => {
                *self = Self::Idle;
                return Ok(Response::TransactionEnd(Tag::new("ROLLBACK")));
            }
            Statement::Commit { chain: false, modifier: None, .. } => {
                return self.commit(db, client).await;
            }
            _ if matches!(self, Self::Aborted) => return Err(ServeError::Aborted),
            Statement::StartTransaction {
                modes,
                modifier: None,
                statements,
                exception: None,
                has_end_keyword: false,
                ..
            } if statements.is_empty() => {
                self.begin(db, Block::Explicit).await?;
                self.configure(modes)?;
                return Ok(Response::TransactionStart(Tag::new("BEGIN")));
            }
            Statement::Set(Set::SetTransaction { modes, snapshot: None, session: false }) => {
                self.configure(modes)?;
                return Ok(Response::Execution(Tag::new("SET")));
            }
            Statement::StartTransaction { .. }
            | Statement::Rollback { .. }
            | Statement::Commit { .. } => {
                return Err(RowError::Unsupported(statement.to_string()).into());
            }
            _ => {}
        }

        self.authorize(&statement)?;
        if let Statement::Lock(lock) = &statement {
            self.lock(lock)?;
            return Ok(Response::Execution(Tag::new("LOCK TABLE")));
        }
        bind_lock(&mut statement)?;
        if setting_call(&statement) {
            use crate::settings::{PENDING, Pending};
            let pending = Pending {
                startup: super::settings::startup(client)?,
                change: std::cell::RefCell::new(None),
            };
            let (response, change) = PENDING
                .scope(pending, async {
                    let response = self.execute(db, client, statement, format).await;
                    (response, PENDING.with(|p| p.change.take()))
                })
                .await;
            let response = response?;
            if let Some((change, local)) = change {
                super::settings::publish(client, self, &change, local)?;
            }
            return Ok(response);
        }
        self.execute(db, client, statement, format).await
    }

    async fn execute(
        &mut self,
        db: &(impl Catalog + Kv),
        client: &(impl ClientInfo + Sync),
        mut statement: Statement,
        format: &Format,
    ) -> Result<Response, ServeError> {
        if let Some(temp) = super::temp::target(client, &statement).await? {
            if !matches!(self, Self::Idle) {
                return Err(RowError::Unsupported(
                    "temporary tables inside a transaction block".into(),
                )
                .into());
            }
            if let Statement::CreateTable(table) = &mut statement {
                if !table.temporary {
                    return Err(RowError::Unsupported(
                        "mixing temporary and permanent tables".into(),
                    )
                    .into());
                }
                table.temporary = false;
            }
            return response(session::execute(&*temp, &statement).await?, format);
        }

        let batch = match self {
            Self::Open { batch, snapshot, .. } => Some((batch, &**snapshot)),
            Self::Idle => None,
            Self::Aborted => return Err(ServeError::Aborted),
        };
        response(
            session::execute_in(db, &statement, batch, &mut crate::Planner::default()).await?,
            format,
        )
    }

    pub(super) async fn commit(
        &mut self,
        db: &impl Kv,
        client: &(impl ClientInfo + Sync),
    ) -> Result<Response, ServeError> {
        let tag = match std::mem::take(self) {
            Self::Aborted => "ROLLBACK",
            Self::Idle => "COMMIT",
            Self::Open { batch, snapshot: _snapshot, scope, .. } => {
                session::commit(db, batch).await?;
                client.session_extensions().insert(scope.permanent);
                "COMMIT"
            }
        };
        Ok(Response::TransactionEnd(Tag::new(tag)))
    }
}

/// An update lock uses optimistic validation of the pinned reads.
fn bind_lock(statement: &mut Statement) -> Result<(), ServeError> {
    if let Statement::Query(query) = statement
        && !query.locks.is_empty()
    {
        if !matches!(
            query.locks.as_slice(),
            [LockClause { lock_type: LockType::Update, of: None, nonblock: None }]
        ) {
            return Err(RowError::Unsupported("this row locking clause".into()).into());
        }
        query.locks.clear();
    }
    Ok(())
}

/// Only an explicit top-level setting projection can publish an effect.
/// A nested call, filter, or a stored routine cannot alter its caller.
fn setting_call(statement: &Statement) -> bool {
    let Statement::Query(query) = statement else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let [SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr)] =
        select.projection.as_slice()
    else {
        return false;
    };
    let setting = |expr: &Expr| {
        matches!(expr, Expr::Function(call)
        if crate::catalog::pg::name(&call.name).as_deref() == Some("set_config"))
    };
    if !setting(expr) {
        return false;
    }
    // A nested call might execute first and make the WHERE predicate false.
    // Count the call sites before granting permission to publish a change.
    let mut seen = false;
    sqlparser::ast::visit_expressions(statement, |expr| {
        if setting(expr) && std::mem::replace(&mut seen, true) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_continue()
}
