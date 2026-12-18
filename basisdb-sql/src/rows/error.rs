//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Row errors preserve the originating SQLSTATE.

/// A statement that fails while it reads or computes rows.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowError {
    /// Preserve the storage failure and its SQLSTATE through expression evaluation.
    #[error(transparent)]
    Read(#[from] crate::kv::KvError),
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
            Self::Read(e) => e.sqlstate(),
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
