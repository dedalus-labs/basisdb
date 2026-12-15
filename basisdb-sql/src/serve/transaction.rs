//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The socket owns one snapshot and its pending writes. Spec 16 uses
//! optimistic validation for FOR UPDATE. A competing commit can proceed,
//! but any write based on an invalidated read will fail with 40001.

use pgwire::api::results::{Response, Tag};
use pgwire::api::{ClientInfo, portal::Format};
use sqlparser::ast::{
    LockClause, LockType, Statement, TransactionAccessMode, TransactionIsolationLevel,
    TransactionMode,
};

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
            } if statements.is_empty()
                && modes.iter().all(|mode| {
                    matches!(
                        mode,
                        TransactionMode::IsolationLevel(
                            TransactionIsolationLevel::ReadCommitted
                                | TransactionIsolationLevel::Serializable
                                | TransactionIsolationLevel::RepeatableRead
                        ) | TransactionMode::AccessMode(TransactionAccessMode::ReadWrite)
                    )
                }) =>
            {
                self.begin(db, Block::Explicit).await?;
                return Ok(Response::TransactionStart(Tag::new("BEGIN")));
            }
            Statement::StartTransaction { .. }
            | Statement::Rollback { .. }
            | Statement::Commit { .. } => {
                return Err(RowError::Unsupported(statement.to_string()).into());
            }
            _ => {}
        }

        bind_lock(&mut statement)?;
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
