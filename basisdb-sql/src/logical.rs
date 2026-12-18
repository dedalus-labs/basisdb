//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The logical IR: statements, relational operators and typed scalar
//! expressions.
//!
//! The binder builds it from SQL with Postgres semantics and types. It knows
//! nothing about where the rows live: the row engine runs it over a table in
//! the KV store, and `lower` turns the shapes the columnar plan can run into
//! that plan.

mod display;

use serde::{Deserialize, Serialize};

use crate::catalog::TableDesc;

/// One bound statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    Query(Logical),
    CreateTable(TableDesc),
    DropTable {
        name: String,
    },
    /// Each row is full width, in the table's column order.
    Insert {
        table: String,
        /// An omitted value takes its column default at execution.
        rows: Vec<Vec<Option<LExpr>>>,
        /// Column positions in output order.
        returning: Vec<usize>,
        /// The single assignment to apply on a primary key conflict.
        on_conflict: Option<(usize, LExpr)>,
    },
    /// Each set names a column by its index in the table.
    Update {
        table: String,
        sets: Vec<(usize, LExpr)>,
        filter: Option<LExpr>,
    },
    Delete {
        table: String,
        filter: Option<LExpr>,
    },
}

/// Null extension happens after ON and before the enclosing filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    /// Bind the right program under each occurrence of the left input.
    Apply,
    /// Preserve a left occurrence even if its dependent input is empty.
    OuterApply,
}

/// Multiplicity is independent of the operation on the two inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOp {
    Union,
    Intersect,
    Except,
}

/// A relational operator. Each yields a list of columns.
#[derive(Debug, Clone, PartialEq)]
pub enum Logical {
    /// The table's columns, in catalog order.
    /// A single empty row supplies the input for a table-free projection.
    Unit,
    Scan {
        table: String,
        width: usize,
    },
    /// Slots in ON follow the left input, then the right input.
    Join {
        left: Box<Logical>,
        right: Box<Logical>,
        kind: JoinKind,
        on: LExpr,
    },
    /// Both inputs have the same arity and compatible representations.
    Set {
        left: Box<Logical>,
        right: Box<Logical>,
        op: SetOp,
        all: bool,
        columns: Vec<(String, LExpr)>,
    },
    Values {
        rows: Vec<Vec<LExpr>>,
        columns: Vec<(String, LExpr)>,
    },
    Filter {
        input: Box<Logical>,
        pred: LExpr,
    },
    /// Each output row is the group keys, then the aggregates.
    Aggregate {
        input: Box<Logical>,
        group: Vec<LExpr>,
        aggs: Vec<LAgg>,
    },
    /// Named output columns.
    Project {
        input: Box<Logical>,
        exprs: Vec<(String, LExpr)>,
    },
    Sort {
        input: Box<Logical>,
        keys: Vec<SortKey>,
    },
    /// Skips `offset` rows, then keeps at most `limit`.
    Limit {
        input: Box<Logical>,
        limit: Option<u64>,
        offset: u64,
    },
}

impl Logical {
    /// The single base relation required by the columnar engine.
    pub fn table(&self) -> Option<&str> {
        match self {
            Self::Unit | Self::Join { .. } | Self::Set { .. } | Self::Values { .. } => None,
            Self::Scan { table, .. } => Some(table),
            Self::Filter { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Project { input, .. }
            | Self::Sort { input, .. }
            | Self::Limit { input, .. } => input.table(),
        }
    }

    /// The number of slots available even when an input produces no rows.
    pub fn width(&self) -> usize {
        match self {
            Self::Unit => 0,
            Self::Scan { width, .. } => *width,
            Self::Join { left, right, .. } => left.width() + right.width(),
            Self::Set { columns, .. } | Self::Values { columns, .. } => columns.len(),
            Self::Filter { input, .. } | Self::Sort { input, .. } | Self::Limit { input, .. } => {
                input.width()
            }
            Self::Project { exprs, .. } => exprs.len(),
            Self::Aggregate { group, aggs, .. } => group.len() + aggs.len(),
        }
    }

    /// The filter applied to the scan itself, before any grouping.
    pub fn scan_filter(&self) -> Option<&LExpr> {
        match self {
            Self::Filter { input, pred } if matches!(**input, Self::Scan { .. }) => Some(pred),
            Self::Unit
            | Self::Join { .. }
            | Self::Set { .. }
            | Self::Values { .. }
            | Self::Scan { .. } => None,
            Self::Filter { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Project { input, .. }
            | Self::Sort { input, .. }
            | Self::Limit { input, .. } => input.scan_filter(),
        }
    }

    /// The named output columns of the select list.
    pub fn columns(&self) -> &[(String, LExpr)] {
        match self {
            Self::Limit { input, .. } | Self::Sort { input, .. } => input.columns(),
            Self::Project { exprs, .. } => exprs,
            Self::Set { columns, .. } | Self::Values { columns, .. } => columns,
            Self::Join { .. }
            | Self::Unit
            | Self::Scan { .. }
            | Self::Filter { .. }
            | Self::Aggregate { .. } => &[],
        }
    }
}

/// One `ORDER BY` key: an input column index, its direction and where its
/// nulls sort.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKey {
    pub column: usize,
    pub desc: bool,
    pub nulls_first: bool,
}

/// A Postgres type of a scalar expression. `Unknown` is the type of a bare
/// `NULL`, which takes the type of whatever it meets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LType {
    Json,
    Text,
    Int,
    Numeric,
    Bool,
    Timestamptz,
    Interval,
    Unknown,
    /// An uninterpreted byte string.
    Bytea,
    /// A timestamp without a time zone.
    Timestamp,
    /// A signed 16-bit integer.
    Int2,
    /// A signed 32-bit integer.
    Int4,
}

impl LType {
    pub(crate) fn is_integer(self) -> bool {
        matches!(self, Self::Int2 | Self::Int4 | Self::Int)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Literal {
    Text(String),
    /// A UTC instant in microseconds since the Unix epoch.
    Timestamp(i64),
    /// The bytes decoded from a hexadecimal literal.
    Bytes(Vec<u8>),
    Int(i64),
    Bool(bool),
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateField {
    Hour,
    Epoch,
}

/// A typed scalar expression over the columns of the operator's input.
#[derive(Debug, Clone, PartialEq)]
pub enum LExpr {
    /// A lexically enclosing row, with depth zero denoting the immediate parent.
    Capture {
        depth: usize,
        index: usize,
        ty: LType,
    },
    /// A single-column subquery with a checked cardinality.
    Scalar {
        query: Box<Logical>,
        ty: LType,
    },
    /// Row existence is independent of row multiplicity.
    Exists(Box<Logical>),
    /// Membership keeps the distinction between an empty set and a NULL record.
    Member {
        expr: Box<LExpr>,
        query: Box<Logical>,
    },
    Column {
        index: usize,
        ty: LType,
    },
    /// `base -> key` yields json, and `base ->> key` (`text`) yields text.
    Get {
        base: Box<LExpr>,
        key: String,
        text: bool,
    },
    Lit(Literal),
    /// `TIMESTAMP WITH TIME ZONE 'epoch'`.
    Epoch,
    /// `INTERVAL 'n microseconds'`.
    IntervalMicros(i64),
    /// `expr::BIGINT`.
    CastInt(Box<LExpr>),
    Arith {
        op: ArithOp,
        left: Box<LExpr>,
        right: Box<LExpr>,
        ty: LType,
    },
    Neg(Box<LExpr>),
    /// Checked integer absolute value.
    Abs(Box<LExpr>),
    /// Inclusive bounds with three-valued comparison semantics.
    Between {
        expr: Box<LExpr>,
        low: Box<LExpr>,
        high: Box<LExpr>,
    },
    Cmp {
        op: CmpOp,
        left: Box<LExpr>,
        right: Box<LExpr>,
    },
    And(Vec<LExpr>),
    Or(Vec<LExpr>),
    Not(Box<LExpr>),
    IsNull {
        expr: Box<LExpr>,
        negated: bool,
    },
    In(Box<LExpr>, Vec<Literal>),
    /// A text match against a literal pattern.
    Like {
        expr: Box<LExpr>,
        pattern: String,
    },
    /// Evaluate alternatives only until the first non-null result.
    Coalesce {
        items: Vec<LExpr>,
        ty: LType,
    },
    /// An optional simple CASE operand is evaluated once.
    Case {
        operand: Option<Box<LExpr>>,
        arms: Vec<(LExpr, LExpr)>,
        otherwise: Option<Box<LExpr>>,
        ty: LType,
    },
    /// `TO_TIMESTAMP(seconds)`.
    ToTimestamp(Box<LExpr>),
    Extract {
        field: DateField,
        expr: Box<LExpr>,
    },
}

/// An aggregate over the rows of one group.
#[derive(Debug, Clone, PartialEq)]
pub enum LAgg {
    CountStar,
    Count(LExpr),
    CountDistinct(LExpr),
    Sum(LExpr),
    /// Mean of non-null integer values, returned as NUMERIC.
    Avg(LExpr),
    Min(LExpr),
    Max(LExpr),
}

impl Literal {
    pub fn ty(&self) -> LType {
        match self {
            Self::Text(_) => LType::Text,
            Self::Bytes(_) => LType::Bytea,
            Self::Timestamp(_) => LType::Timestamptz,
            Self::Int(n) if i32::try_from(*n).is_ok() => LType::Int4,
            Self::Int(_) => LType::Int,
            Self::Bool(_) => LType::Bool,
            Self::Null => LType::Unknown,
        }
    }
}

impl LExpr {
    pub fn ty(&self) -> LType {
        match self {
            Self::Capture { ty, .. }
            | Self::Scalar { ty, .. }
            | Self::Column { ty, .. }
            | Self::Arith { ty, .. }
            | Self::Coalesce { ty, .. }
            | Self::Case { ty, .. } => *ty,
            Self::Get { text: false, .. } => LType::Json,
            Self::Get { text: true, .. } => LType::Text,
            Self::Lit(lit) => lit.ty(),
            Self::Abs(e) if e.ty().is_integer() => e.ty(),
            Self::CastInt(_) | Self::Abs(_) => LType::Int,
            Self::Neg(e) => e.ty(),
            Self::Epoch | Self::ToTimestamp(_) => LType::Timestamptz,
            Self::IntervalMicros(_) => LType::Interval,
            Self::Cmp { .. }
            | Self::And(_)
            | Self::Or(_)
            | Self::Not(_)
            | Self::IsNull { .. }
            | Self::Exists(_)
            | Self::Member { .. }
            | Self::Between { .. }
            | Self::Like { .. }
            | Self::In(..) => LType::Bool,
            Self::Extract { .. } => LType::Numeric,
        }
    }

    /// Rebuilds this node with `f` applied to each direct child expression.
    pub fn try_map_children<E>(
        self,
        mut f: impl FnMut(Self) -> Result<Self, E>,
    ) -> Result<Self, E> {
        let child = |e: Box<Self>, f: &mut dyn FnMut(Self) -> Result<Self, E>| f(*e).map(Box::new);
        Ok(match self {
            Self::Member { expr, query } => Self::Member { expr: child(expr, &mut f)?, query },
            leaf @ (Self::Capture { .. }
            | Self::Scalar { .. }
            | Self::Exists(_)
            | Self::Column { .. }
            | Self::Lit(_)
            | Self::Epoch
            | Self::IntervalMicros(_)) => leaf,
            Self::Get { base, key, text } => Self::Get { base: child(base, &mut f)?, key, text },
            Self::CastInt(e) => Self::CastInt(child(e, &mut f)?),
            Self::Abs(e) => Self::Abs(child(e, &mut f)?),
            Self::Between { expr, low, high } => Self::Between {
                expr: child(expr, &mut f)?,
                low: child(low, &mut f)?,
                high: child(high, &mut f)?,
            },
            Self::Neg(e) => Self::Neg(child(e, &mut f)?),
            Self::Not(e) => Self::Not(child(e, &mut f)?),
            Self::IsNull { expr, negated } => Self::IsNull { expr: child(expr, &mut f)?, negated },
            Self::Arith { op, left, right, ty } => {
                Self::Arith { op, left: child(left, &mut f)?, right: child(right, &mut f)?, ty }
            }
            Self::Cmp { op, left, right } => {
                Self::Cmp { op, left: child(left, &mut f)?, right: child(right, &mut f)? }
            }
            Self::Like { expr, pattern } => Self::Like { expr: child(expr, &mut f)?, pattern },
            Self::In(e, list) => Self::In(child(e, &mut f)?, list),
            Self::ToTimestamp(e) => Self::ToTimestamp(child(e, &mut f)?),
            Self::Extract { field, expr } => Self::Extract { field, expr: child(expr, &mut f)? },
            Self::And(items) => Self::And(items.into_iter().map(&mut f).collect::<Result<_, _>>()?),
            Self::Or(items) => Self::Or(items.into_iter().map(&mut f).collect::<Result<_, _>>()?),
            Self::Coalesce { items, ty } => Self::Coalesce {
                items: items.into_iter().map(&mut f).collect::<Result<_, _>>()?,
                ty,
            },
            Self::Case { operand, arms, otherwise, ty } => Self::Case {
                operand: operand.map(|e| child(e, &mut f)).transpose()?,
                arms: arms
                    .into_iter()
                    .map(|(when, then)| Ok((f(when)?, f(then)?)))
                    .collect::<Result<_, E>>()?,
                otherwise: otherwise.map(|e| child(e, &mut f)).transpose()?,
                ty,
            },
        })
    }
}

impl LAgg {
    pub fn ty(&self) -> LType {
        match self {
            Self::CountStar | Self::Count(_) | Self::CountDistinct(_) => LType::Int,
            Self::Sum(e) if matches!(e.ty(), LType::Int2 | LType::Int4) => LType::Int,
            Self::Sum(_) | Self::Avg(_) => LType::Numeric,
            Self::Min(e) | Self::Max(e) => e.ty(),
        }
    }
}
