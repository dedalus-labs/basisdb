//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Validate query modifiers at their lexical position.

use sqlparser::ast::{LockClause, LockType, Query};

use crate::bind::reject;
use crate::error::{SqlError, unsupported};

pub(super) enum Position {
    Statement,
    Nested,
}

impl Position {
    pub(super) fn check(self, query: &Query) -> Result<(), SqlError> {
        let Query {
            with: _,
            body: _,
            order_by: _,
            limit_clause: _,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = query;
        // Writers validate their pinned reads at commit. A top-level
        // FOR UPDATE needs no extra operator. Preserve the syntax for the
        // read-only check at execution, even when prepared in another block.
        match (self, locks.as_slice()) {
            (_, [])
            | (
                Self::Statement,
                [LockClause { lock_type: LockType::Update, of: None, nonblock: None }],
            ) => {}
            (Self::Nested, [lock]) => return Err(unsupported(format!("{lock} in a subquery"))),
            (_, [lock]) => return Err(unsupported(lock.to_string())),
            _ => return Err(unsupported("multiple row locking clauses")),
        }
        reject(&[
            (fetch.is_some(), "FETCH"),
            (for_clause.is_some(), "FOR clauses"),
            (settings.is_some(), "SETTINGS"),
            (format_clause.is_some(), "FORMAT"),
            (!pipe_operators.is_empty(), "pipe operators"),
        ])
    }
}
