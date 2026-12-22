//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar types and literals shared by the binder and execution engine.

use super::Element;
use serde::{Deserialize, Serialize};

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
    /// Civil time at the declared fractional precision.
    Time(u8),
    /// Days since the PostgreSQL epoch.
    Date,
    Double,
    Uuid,
    Bit(Option<u32>),
    VarBit(Option<u32>),
    /// A declared timestamp precision below the microsecond default.
    TimestampPrecision {
        digits: u8,
        zoned: bool,
    },
    /// A transient array with a fixed element type.
    Array(Element),
    /// A wall clock and fixed displacement at the specified precision.
    Timetz(u8),
    /// Single-precision IEEE binary32.
    Real,
    /// A PostgreSQL object identifier in the unsigned 32-bit domain.
    Oid,
}

impl LType {
    /// The result of a binary operation on integers uses the wider operand.
    pub(crate) fn wider(self, b: LType) -> LType {
        if self == LType::Int || b == LType::Int {
            LType::Int
        } else if self == LType::Int4 || b == LType::Int4 {
            LType::Int4
        } else {
            LType::Int2
        }
    }

    /// Typmods constrain assignment and casts, not comparison or dispatch.
    pub(crate) fn base(self) -> Self {
        match self {
            Self::TimestampPrecision { zoned: true, .. } => Self::Timestamptz,
            Self::TimestampPrecision { zoned: false, .. } => Self::Timestamp,
            other => other,
        }
    }

    pub(crate) fn precision(self) -> u8 {
        match self {
            Self::Time(p) | Self::Timetz(p) | Self::TimestampPrecision { digits: p, .. } => p,
            _ => 6,
        }
    }

    /// Calendar comparisons can mix dates, civil timestamps and instants.
    pub(crate) fn is_calendar(self) -> bool {
        matches!(self.base(), Self::Date | Self::Timestamp | Self::Timestamptz)
    }

    pub(crate) fn is_float(self) -> bool {
        matches!(self, Self::Real | Self::Double)
    }

    pub(crate) fn is_integer(self) -> bool {
        matches!(self, Self::Int2 | Self::Int4 | Self::Int)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Literal {
    Float(basisdb_mvcc::OrderedF64),
    Decimal(String),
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

impl From<Option<String>> for Literal {
    fn from(text: Option<String>) -> Self {
        text.map_or(Self::Null, Self::Text)
    }
}

impl Literal {
    pub fn ty(&self) -> LType {
        match self {
            Self::Float(_) => LType::Double,
            Self::Decimal(_) => LType::Numeric,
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
