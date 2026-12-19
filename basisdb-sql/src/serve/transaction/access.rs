//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A pinned MVCC version covers both schema and data. An ACCESS SHARE
//! request validates its relations on that version. Concurrent DDL can
//! publish a new descriptor without invalidating this reader's version.

use sqlparser::ast::{
    Lock, LockTableMode, Statement, TransactionAccessMode, TransactionIsolationLevel,
    TransactionMode,
};

use super::{Block, ServeError, Transaction};
use crate::rows::RowError;
use crate::write::Plan;

impl Transaction {
    pub(super) fn configure(&mut self, modes: &[TransactionMode]) -> Result<(), ServeError> {
        let Self::Open { block: Block::Explicit, scope, .. } = self else {
            return Err(ServeError::OutsideTransaction("SET TRANSACTION"));
        };
        if scope.started && !modes.is_empty() {
            return Err(ServeError::TransactionStarted);
        }
        for mode in modes {
            match mode {
                TransactionMode::IsolationLevel(TransactionIsolationLevel::ReadUncommitted) => {
                    return Err(RowError::Unsupported(mode.to_string()).into());
                }
                TransactionMode::IsolationLevel(level) => scope.current.isolation = *level,
                TransactionMode::AccessMode(access) => {
                    scope.current.read_only = *access == TransactionAccessMode::ReadOnly;
                }
            }
        }
        Ok(())
    }

    /// Gate the execution path before even allocating an identity or
    /// acknowledging COPY IN. Preparing or describing a query has no effect.
    pub(in crate::serve) fn authorize(&mut self, statement: &Statement) -> Result<(), ServeError> {
        let Self::Open { scope, .. } = self else { return Ok(()) };
        scope.started = true;
        Self::check_access(statement, scope.current.read_only)
    }

    pub(in crate::serve) fn check_access(
        statement: &Statement,
        read_only: bool,
    ) -> Result<(), ServeError> {
        if !read_only {
            return Ok(());
        }
        let command = match statement {
            Statement::Query(query) if query.locks.is_empty() => return Ok(()),
            Statement::Query(_) => "SELECT FOR UPDATE",
            Statement::Lock(_)
            | Statement::Explain { analyze: false, .. }
            | Statement::Copy { to: true, .. } => return Ok(()),
            Statement::Copy { .. } => "COPY FROM",
            Statement::Insert(_) => "INSERT",
            Statement::Update(_) => "UPDATE",
            Statement::Delete(_) => "DELETE",
            Statement::Truncate(_) => "TRUNCATE",
            Statement::CreateTable(_) => "CREATE TABLE",
            Statement::CreateView(_) => "CREATE VIEW",
            Statement::CreateIndex(_) => "CREATE INDEX",
            Statement::AlterTable(_) => "ALTER TABLE",
            Statement::Drop { .. } => "DROP",
            _ => "this command",
        };
        Err(ServeError::ReadOnly(command))
    }

    pub(super) fn lock(&mut self, lock: &Lock) -> Result<(), ServeError> {
        let Self::Open { block: Block::Explicit, batch, snapshot, .. } = self else {
            return Err(ServeError::OutsideTransaction("LOCK TABLE"));
        };
        if lock.lock_mode != Some(LockTableMode::AccessShare) {
            return Err(RowError::Unsupported(lock.to_string()).into());
        }
        let mut plan = Plan::new(&**snapshot, batch, true);
        for target in &lock.tables {
            let name = crate::bind::relation_name(&target.name).map_err(crate::Error::from)?;
            plan.require_table(&name)?;
        }
        Ok(())
    }
}
