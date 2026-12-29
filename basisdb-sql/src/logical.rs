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
mod function;
mod window;
pub use function::Function;
pub use window::{Element, OrderTerm, Window, WindowFunction};

mod types;
pub use types::{ArithOp, CmpOp, DateField, LType, Literal};

use crate::catalog::TableDesc;

/// One bound statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    Query(Logical),
    /// Inspect the statement without executing its reads or writes.
    Explain(Logical),
    CreateTable {
        table: TableDesc,
        unique: Vec<Vec<String>>,
    },
    DropTable {
        names: Vec<String>,
        if_exists: bool,
    },
    /// Each row is full width, in the table's column order.
    Insert {
        table: String,
        source: InsertSource,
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

/// Each insert row is in destination-column order. An absent slot requests
/// the column default, while an explicit SQL NULL is a present expression.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    /// VALUES or a single all-default row.
    Values(Vec<Vec<Option<LExpr>>>),
    /// The assignment expressions read the query's projected slots.
    Query { input: Box<Logical>, assignments: Vec<Option<LExpr>> },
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
    /// References to the same WITH binding share one materialization.
    Common(std::sync::Arc<Logical>),
    /// A recursive term reads the preceding frontier by the seed's identity.
    Recursive {
        seed: std::sync::Arc<Logical>,
        step: Box<Logical>,
        all: bool,
    },
    Scan {
        table: String,
        alias: Option<String>,
        width: usize,
    },
    /// A function returning named rows in FROM.
    Expand {
        op: crate::catalog::pg::Builtin,
        args: Vec<LExpr>,
        columns: Vec<(String, LExpr)>,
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
    /// Each window appends one output slot in original input order.
    Window {
        input: Box<Logical>,
        windows: Vec<Window>,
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
            Self::Unit
            | Self::Expand { .. }
            | Self::Recursive { .. }
            | Self::Common(_)
            | Self::Window { .. }
            | Self::Join { .. }
            | Self::Set { .. }
            | Self::Values { .. } => None,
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
            Self::Common(plan) | Self::Recursive { seed: plan, .. } => plan.width(),
            Self::Window { input, windows } => input.width() + windows.len(),
            Self::Scan { width, .. } => *width,
            Self::Join { left, right, .. } => left.width() + right.width(),
            Self::Expand { columns, .. }
            | Self::Set { columns, .. }
            | Self::Values { columns, .. } => columns.len(),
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
            | Self::Expand { .. }
            | Self::Recursive { .. }
            | Self::Common(_)
            | Self::Window { .. }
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
            Self::Common(plan) | Self::Recursive { seed: plan, .. } => plan.columns(),
            Self::Expand { columns, .. }
            | Self::Set { columns, .. }
            | Self::Values { columns, .. } => columns,
            Self::Join { .. }
            | Self::Unit
            | Self::Scan { .. }
            | Self::Filter { .. }
            | Self::Window { .. }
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
        query: std::sync::Arc<Logical>,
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
    Call {
        function: Function,
        args: Vec<LExpr>,
    },
    Bit {
        op: crate::bits::BitOp,
        args: Vec<LExpr>,
    },
    /// A parameter or constant with an explicit type.
    Typed {
        value: Literal,
        ty: LType,
    },
    /// Runtime conversions preserve short circuiting.
    Cast {
        expr: Box<LExpr>,
        ty: LType,
    },
    InputValid {
        expr: Box<LExpr>,
        target: crate::input::InputType,
    },
    /// EXTRACT returns a decimal, `date_part` returns a double.
    DatePart {
        expr: Box<LExpr>,
        unit: String,
        ty: LType,
    },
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
    In(Box<LExpr>, Vec<LExpr>),
    /// A text match against a nullable text literal or bound parameter.
    Like {
        expr: Box<LExpr>,
        pattern: Option<String>,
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
    Distinct(Box<LAgg>),
    /// Concatenate non-NULL text inputs in arrival order.
    StringAgg(LExpr, String),
    Array {
        value: LExpr,
        order: Vec<OrderTerm>,
        element: Element,
    },
    Sum(LExpr),
    /// Mean of non-null integer values, returned as NUMERIC.
    Avg(LExpr),
    Min(LExpr),
    Max(LExpr),
}

impl LExpr {
    pub fn ty(&self) -> LType {
        match self {
            Self::Typed { ty, .. }
            | Self::Cast { ty, .. }
            | Self::DatePart { ty, .. }
            | Self::Capture { ty, .. }
            | Self::Scalar { ty, .. }
            | Self::Column { ty, .. }
            | Self::Arith { ty, .. }
            | Self::Coalesce { ty, .. }
            | Self::Case { ty, .. } => *ty,
            Self::Get { text: false, .. } => LType::Json,
            Self::Get { text: true, .. } => LType::Text,
            Self::Lit(lit) => lit.ty(),
            Self::Call { function, .. } => function.ty(),
            Self::Bit { op, .. } => op.ty(),
            Self::Abs(e) if e.ty().is_integer() || e.ty().is_float() => e.ty(),
            Self::CastInt(_) | Self::Abs(_) => LType::Int,
            Self::Neg(e) => e.ty(),
            Self::Epoch | Self::ToTimestamp(_) => LType::Timestamptz,
            Self::IntervalMicros(_) => LType::Interval,
            Self::InputValid { .. }
            | Self::Cmp { .. }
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
            Self::Call { function, args } => Self::Call {
                function,
                args: args.into_iter().map(&mut f).collect::<Result<_, _>>()?,
            },
            Self::Bit { op, args } => {
                Self::Bit { op, args: args.into_iter().map(&mut f).collect::<Result<_, _>>()? }
            }
            Self::Member { expr, query } => Self::Member { expr: child(expr, &mut f)?, query },
            leaf @ (Self::Capture { .. }
            | Self::Scalar { .. }
            | Self::Exists(_)
            | Self::Column { .. }
            | Self::Typed { .. }
            | Self::Lit(_)
            | Self::Epoch
            | Self::IntervalMicros(_)) => leaf,
            Self::Get { base, key, text } => Self::Get { base: child(base, &mut f)?, key, text },
            Self::Cast { expr, ty } => Self::Cast { expr: child(expr, &mut f)?, ty },
            Self::InputValid { expr, target } => {
                Self::InputValid { expr: child(expr, &mut f)?, target }
            }
            Self::DatePart { expr, unit, ty } => {
                Self::DatePart { expr: child(expr, &mut f)?, unit, ty }
            }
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
            Self::In(e, list) => {
                Self::In(child(e, &mut f)?, list.into_iter().map(&mut f).collect::<Result<_, _>>()?)
            }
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
            Self::Distinct(inner) => inner.ty(),
            Self::CountStar | Self::Count(_) => LType::Int,
            Self::StringAgg(..) => LType::Text,
            Self::Array { element, .. } => LType::Array(*element),
            Self::Sum(e) | Self::Avg(e) if e.ty() == LType::Interval => LType::Interval,
            Self::Sum(e) if e.ty().is_float() => e.ty(),
            Self::Avg(e) if e.ty().is_float() => LType::Double,
            Self::Sum(e) if matches!(e.ty(), LType::Int2 | LType::Int4) => LType::Int,
            Self::Sum(_) | Self::Avg(_) => LType::Numeric,
            Self::Min(e) | Self::Max(e) => e.ty(),
        }
    }
}
