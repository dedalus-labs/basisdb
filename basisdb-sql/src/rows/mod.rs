//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The row engine: runs a logical query over all its inputs at
//! one snapshot, with Postgres semantics.

mod aggregate;
mod eval;
mod execute;
mod join;
mod region;
pub(crate) use execute::Execution;
mod numeric;
mod order;

use basisdb_mvcc::Value;

pub(crate) use eval::{eval, to_value};

/// Whether a WHERE or HAVING predicate keeps `row`. Only TRUE keeps it, so
/// NULL drops it like FALSE.
pub(crate) fn keeps(pred: &crate::logical::LExpr, row: &[Value]) -> Result<bool, RowError> {
    Ok(eval(pred, row)? == Value::Bool(true))
}

use crate::logical::Logical;

/// A statement that fails while it reads or computes rows.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowError {
    /// The plan exceeds a materialization or input limit.
    #[error("Query exceeded the limit on {0}.")]
    Limit(&'static str),
    /// A scalar subquery returned more than one row.
    #[error("More than one row returned by a subquery used as an expression.")]
    Cardinality,
    /// One `INSERT ... ON CONFLICT DO UPDATE` proposed the same key twice.
    #[error("ON CONFLICT DO UPDATE cannot affect row {0} a second time.")]
    ConflictTwice(String),
    #[error("The value of {0} is out of range for type bigint.")]
    Overflow(String),
    /// A value exceeds the declared character limit.
    #[error("Value exceeds varchar({0}).")]
    StringTooLong(u32),
    #[error("Division by zero.")]
    DivisionByZero,
    /// Preserve the original SQLSTATE for invalid input.
    #[error(transparent)]
    Input(#[from] crate::SqlError),
    #[error("Column {column} of table {table} cannot hold NULL.")]
    NotNull { table: String, column: String },
    #[error("Table {table} already has a row with primary key {key}.")]
    Unique { table: String, key: String },
    /// A secondary index already owns the proposed key.
    #[error("Duplicate key violates unique index {0}.")]
    UniqueIndex(String),
    #[error("Table {0} already exists.")]
    DuplicateTable(String),
    #[error("Table {0} does not exist.")]
    UndefinedTable(String),
    #[error("The statement changes {rows} rows. The limit is {limit}.")]
    TooManyRows { rows: usize, limit: usize },
    #[error("Another statement changed what this one read. Retry it.")]
    Conflict,
    #[error("The row engine cannot compute {0}.")]
    Unsupported(String),
    #[error("A stored row or table description does not decode: {0}")]
    Corrupt(String),
}

impl RowError {
    /// The Postgres error code a client sees.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Cardinality | Self::ConflictTwice(_) => "21000",
            Self::Overflow(_) => "22003",
            Self::StringTooLong(_) => "22001",
            Self::DivisionByZero => "22012",
            Self::Input(error) => error.sqlstate(),
            Self::NotNull { .. } => "23502",
            Self::Unique { .. } | Self::UniqueIndex(_) => "23505",
            Self::DuplicateTable(_) => "42P07",
            Self::UndefinedTable(_) => "42P01",
            Self::Limit(_) | Self::TooManyRows { .. } => "54000",
            Self::Conflict => "40001",
            Self::Unsupported(_) => "0A000",
            Self::Corrupt(_) => "XX000",
        }
    }
}

/// Runs `plan` over `rows`, the scanned table's rows in key order.
pub fn run(plan: &Logical, rows: Vec<Vec<Value>>) -> Result<Vec<Vec<Value>>, RowError> {
    let mut input = Some(rows);
    Execution::new(&mut crate::Planner::new(0), &mut |_, _| {
        input.take().ok_or_else(|| RowError::Unsupported("more than one preloaded scan".into()))
    })
    .run(plan)
}
