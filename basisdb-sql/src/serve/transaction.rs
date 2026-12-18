//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The socket owns one snapshot and its pending writes. Spec 16 uses
//! optimistic validation for FOR UPDATE. A competing commit can proceed,
//! but any write based on an invalidated read will fail with 40001.

use pgwire::api::results::{Response, Tag};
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
        batch: Batch,
        snapshot: Pinned,
    },
    Aborted,
}

impl Transaction {
    pub(super) async fn run(
        &mut self,
        db: &(impl Catalog + Kv),
        mut statement: Statement,
    ) -> Result<Response, ServeError> {
        match &statement {
            Statement::Rollback { chain: false, savepoint: None } => {
                *self = Self::Idle;
                return Ok(Response::TransactionEnd(Tag::new("ROLLBACK")));
            }
            Statement::Commit { chain: false, modifier: None, .. } => {
                return self.commit(db).await;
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
                if !matches!(self, Self::Idle) {
                    return Err(ServeError::Nested);
                }
                *self = Self::Open { batch: Batch::default(), snapshot: db.snapshot().await? };
                return Ok(Response::TransactionStart(Tag::new("BEGIN")));
            }
            Statement::StartTransaction { .. }
            | Statement::Rollback { .. }
            | Statement::Commit { .. } => {
                return Err(RowError::Unsupported(statement.to_string()).into());
            }
            _ => {}
        }

        if let Statement::Query(query) = &mut statement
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
        let batch = match self {
            Self::Open { batch, snapshot } => Some((batch, &**snapshot)),
            Self::Idle => None,
            Self::Aborted => return Err(ServeError::Aborted),
        };
        response(session::execute_in(db, &statement, batch, &mut crate::Planner::default()).await?)
    }

    async fn commit(&mut self, db: &impl Kv) -> Result<Response, ServeError> {
        let tag = match std::mem::take(self) {
            Self::Aborted => "ROLLBACK",
            Self::Idle => "COMMIT",
            Self::Open { batch, snapshot: _snapshot } => {
                session::commit(db, batch).await?;
                "COMMIT"
            }
        };
        Ok(Response::TransactionEnd(Tag::new(tag)))
    }
}
