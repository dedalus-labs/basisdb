//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use crate::logical::LType;

/// A statement that does not parse or bind.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SqlError {
    #[error("no schema has been selected to create in")]
    MissingSchema,
    #[error(
        r#"table "{name}" has {available} columns available but {specified} columns specified"#
    )]
    AliasWidth { name: String, available: usize, specified: usize },
    #[error(transparent)]
    Routine(#[from] crate::routine::Error),
    #[error("cannot insert a non-DEFAULT value into column \"{0}\"")]
    Generated(String),
    #[error(transparent)]
    Interval(#[from] crate::interval::IntervalError),
    #[error("invalid input length for type uuid")]
    UuidLength(usize),
    #[error("interval out of range for UUID version 7")]
    InfiniteUuidShift,
    #[error("timestamp out of range for UUID version 7")]
    UuidTimestamp,
    #[error("timestamp cannot be NaN")]
    NotATimestamp,
    #[error("there is no parameter {0}")]
    InvalidParameter(String),
    #[error("could not determine data type of parameter ${0}")]
    IndeterminateParameter(usize),
    #[error("invalid input syntax for type {ty}: \"{text}\"")]
    Input { ty: LType, text: String },
    #[error(transparent)]
    Temporal(#[from] crate::temporal::TemporalError),
    #[error(transparent)]
    Bit(#[from] crate::bits::BitError),
    #[error("LIKE pattern must not end with escape character")]
    InvalidLikeEscape,
    #[error("operator is not unique: {0}")]
    AmbiguousOperator(String),
    #[error("operator does not exist: {0}")]
    MissingOperator(String),
    #[error("operator does not exist: {op} {ty}")]
    MissingUnary { op: char, ty: LType },
    #[error("cannot cast type {from} to {to}")]
    InvalidCast { from: &'static str, to: &'static str },
    #[error("{source}")]
    Located { source: Box<SqlError>, at: sqlparser::tokenizer::Location },
    #[error("The statement is not valid SQL: {0}")]
    Syntax(String),
    /// A value has no valid textual representation for the target type.
    #[error("Invalid input syntax for type {0}.")]
    InvalidText(LType),
    /// The supplied integer exceeds the target width.
    #[error(r#"value "{text}" is out of range for type {ty}"#)]
    IntegerInput { text: String, ty: LType },
    #[error("value too long for type character varying({0})")]
    VarcharLength(u32),
    #[error("{0} out of range")]
    IntegerRange(LType),
    #[error("OID out of range")]
    OidRange,
    #[error(r#""{text}" is out of range for type {ty}"#)]
    FloatInput { text: String, ty: LType },
    #[error("value out of range: {0}")]
    FloatRange(&'static str),
    /// Valid SQL that BasisDB refuses rather than approximates.
    #[error("BasisDB does not support {construct}.")]
    Unsupported { construct: String },
    #[error(r#"cannot modify read-only view "{0}""#)]
    ReadOnlyView(String),
    #[error("Relation {0} does not exist.")]
    UnknownTable(String),
    #[error("Column reference {0} is ambiguous.")]
    Ambiguous(String),
    #[error("Relation {0} is named more than once.")]
    DuplicateRelation(String),
    #[error("Column {0} does not exist.")]
    UnknownColumn(String),
    #[error("Operator {operator} does not exist for {operands}.")]
    Operator { operator: String, operands: String },
    #[error("Column {0} must appear in GROUP BY or be used in an aggregate function.")]
    Ungrouped(String),
    #[error("Aggregate functions are not allowed in {0}.")]
    AggregateNotAllowed(&'static str),
    #[error("The argument of {clause} must be boolean, not {ty}.")]
    NotBoolean { clause: &'static str, ty: LType },
    #[error("Column {0} is named more than once.")]
    DuplicateColumn(String),
    #[error(r#"multiple assignments to same column "{0}""#)]
    MultipleAssignments(String),
    #[error("{0}")]
    InvalidTableDefinition(String),
    #[error(
        "The table name {0} must be lower-case letters, digits and underscores, starting with a letter or underscore, at most 63 bytes."
    )]
    InvalidName(String),
    #[error("Column {column} is of type {expected} but the expression is of type {found}.")]
    DatatypeMismatch { column: String, expected: LType, found: LType },
}

impl SqlError {
    pub(crate) fn at(self, at: sqlparser::tokenizer::Location) -> Self {
        Self::Located { source: Box::new(self), at }
    }

    /// The Postgres error code a client sees.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Routine(error) => error.sqlstate(),
            Self::InvalidParameter(_) => "42P02",
            Self::IndeterminateParameter(_) => "42P18",
            Self::NotATimestamp | Self::InfiniteUuidShift | Self::UuidTimestamp => "22008",
            Self::UuidLength(_) => "22023",
            Self::Input { .. } | Self::InvalidText(_) => "22P02",
            Self::Temporal(error) => error.sqlstate(),
            Self::Interval(e) => e.sqlstate(),
            Self::Bit(error) => error.sqlstate(),
            Self::InvalidLikeEscape => "22025",
            Self::AmbiguousOperator(_) => "42725",
            Self::InvalidCast { .. } => "42846",
            Self::Located { source, .. } => source.sqlstate(),
            Self::Generated(_) => "428C9",
            Self::Syntax(_) | Self::MultipleAssignments(_) => "42601",

            Self::VarcharLength(_) => "22001",
            Self::IntegerInput { .. }
            | Self::OidRange
            | Self::IntegerRange(_)
            | Self::FloatInput { .. }
            | Self::FloatRange(_) => "22003",
            Self::Unsupported { .. } => "0A000",
            Self::ReadOnlyView(_) => "55000",
            Self::MissingSchema => "3F000",
            Self::UnknownTable(_) => "42P01",
            Self::Ambiguous(_) => "42702",
            Self::DuplicateRelation(_) => "42712",
            Self::UnknownColumn(_) => "42703",
            Self::Operator { .. } | Self::MissingUnary { .. } | Self::MissingOperator(_) => "42883",
            Self::Ungrouped(_) | Self::AggregateNotAllowed(_) => "42803",
            Self::NotBoolean { .. } | Self::DatatypeMismatch { .. } => "42804",
            Self::DuplicateColumn(_) => "42701",
            Self::InvalidTableDefinition(_) => "42P16",
            Self::InvalidName(_) => "42602",
            Self::AliasWidth { .. } => "42P10",
        }
    }
}

pub(crate) fn unsupported(construct: impl Into<String>) -> SqlError {
    SqlError::Unsupported { construct: construct.into() }
}
