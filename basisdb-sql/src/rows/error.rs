//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Row errors preserve the originating SQLSTATE.

use crate::catalog::{TableDesc, pg};
use basisdb_mvcc::Value;

/// A statement that fails while it reads or computes rows.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowError {
    #[error(r#"unrecognized configuration parameter "{0}""#)]
    UnknownSetting(String),
    #[error(r#"invalid value for parameter "{name}": "{value}""#)]
    InvalidSetting { name: &'static str, value: String },
    #[error(transparent)]
    Interval(#[from] crate::interval::IntervalError),
    #[error(transparent)]
    Bit(#[from] crate::bits::BitError),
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
    #[error("division by zero")]
    DivisionByZero,
    #[error("{0}")]
    InvalidPower(&'static str),
    /// Preserve the original SQLSTATE for invalid input.
    #[error(transparent)]
    Input(#[from] crate::SqlError),
    #[error("Column {column} of table {table} cannot hold NULL.")]
    NotNull { table: String, column: String },
    /// A primary or secondary unique index already owns the proposed key.
    #[error(r#"duplicate key value violates unique constraint "{name}""#)]
    UniqueIndex { table: String, name: String, columns: String, values: String },
    #[error("Table {0} already exists.")]
    DuplicateTable(String),
    #[error(r#""{name}" is not a {kind}"#)]
    WrongObject { name: String, kind: &'static str },
    #[error("cannot drop {kind} {name} because other objects depend on it")]
    DependentViews { name: String, kind: &'static str },
    #[error("Table {0} does not exist.")]
    UndefinedTable(String),
    #[error(r#"index "{0}" does not exist"#)]
    UndefinedIndex(String),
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
    /// Render the key in declared index order using the session's SQL type
    /// formatting. Successful writes never need to allocate column labels.
    pub(crate) fn unique(
        table: &TableDesc,
        name: String,
        positions: &[usize],
        row: &[Value],
    ) -> Self {
        let mut columns = Vec::with_capacity(positions.len());
        let mut values = Vec::with_capacity(positions.len());
        for &i in positions {
            let column = &table.columns[i];
            columns.push(pg::identifier(&column.name));
            match crate::routine::text(&row[i], column.ty) {
                Ok(value) => values.push(value),
                Err(error) => return error,
            }
        }
        Self::UniqueIndex {
            table: table.name.clone(),
            name,
            columns: columns.join(", "),
            values: values.join(", "),
        }
    }

    /// The Postgres error code a client sees.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::UnknownSetting(_) | Self::UndefinedIndex(_) => "42704",
            Self::InvalidSetting { .. } => "22023",
            Self::Interval(e) => e.sqlstate(),
            Self::Bit(e) => e.sqlstate(),
            Self::Read(e) => e.sqlstate(),
            Self::Cardinality | Self::ConflictTwice(_) => "21000",
            Self::Overflow(_) => "22003",
            Self::InvalidPower(_) => "2201F",
            Self::DivisionByZero => "22012",
            Self::Input(error) => error.sqlstate(),
            Self::NotNull { .. } => "23502",
            Self::UniqueIndex { .. } => "23505",
            Self::DuplicateTable(_) => "42P07",
            Self::UndefinedTable(_) => "42P01",
            Self::WrongObject { .. } => "42809",
            Self::DependentViews { .. } => "2BP01",
            Self::Limit(_) | Self::TooManyRows { .. } => "54000",
            Self::Conflict => "40001",
            Self::Unsupported(_) => "0A000",
            Self::Corrupt(_) => "XX000",
        }
    }
}
