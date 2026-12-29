//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use crate::error::SqlError;
use crate::logical::{ArithOp, LType};

pub(super) fn is_numeric(ty: LType) -> bool {
    ty.is_integer() || ty.is_float() || ty == LType::Numeric
}

/// Whether two types compare: equal, both numeric, or one an untyped NULL.
pub(super) fn is_compatible(a: LType, b: LType) -> bool {
    let bit = |t| matches!(t, LType::Bit(_) | LType::VarBit(_));
    (bit(a) && bit(b))
        || matches!((a, b), (LType::Time(_), LType::Time(_)) | (LType::Timetz(_), LType::Timetz(_)))
        || a.base() == b.base()
        || (a.is_calendar() && b.is_calendar())
        || a == LType::Unknown
        || b == LType::Unknown
        || (is_numeric(a) && is_numeric(b))
}

/// The type of a CASE whose branches so far have type `acc` and whose next
/// branch has type `next`.
pub(in crate::bind) fn unify(
    clause: &'static str,
    acc: LType,
    next: LType,
) -> Result<LType, SqlError> {
    match (acc, next) {
        (LType::Unknown, ty) | (ty, LType::Unknown) => Ok(ty),
        (a, b) if a == b => Ok(a),
        (LType::Oid, LType::Int4 | LType::Int2) | (LType::Int4 | LType::Int2, LType::Oid) => {
            Ok(LType::Oid)
        }
        (a, b) if a.is_integer() && b.is_integer() => Ok(a.wider(b)),
        (a, b) if is_numeric(a) && is_numeric(b) => {
            if a == LType::Double || b == LType::Double {
                Ok(LType::Double)
            } else if a.is_float() || b.is_float() {
                Ok(LType::Real)
            } else {
                Ok(LType::Numeric)
            }
        }
        (a, b) => {
            Err(SqlError::Operator { operator: clause.into(), operands: format!("{a} and {b}") })
        }
    }
}

pub(super) fn arith_type(op: ArithOp, l: LType, r: LType) -> Option<LType> {
    use ArithOp::{Add, Div, Mul, Sub};
    use LType::{Date, Double, Interval, Numeric, Time, Timestamp, Timestamptz, Timetz, Unknown};
    match (op, l.base(), r.base()) {
        (Add | Sub, Interval, Interval)
        | (Sub, Time(_), Time(_))
        | (Sub, Timestamp, Timestamp)
        | (Sub, Timestamptz, Timestamptz) => Some(Interval),
        (Div | Mul, Interval, n) | (Mul, n, Interval) if is_numeric(n) => Some(Interval),
        (Add | Sub, Date | Timestamp, Interval)
        | (Add, Interval, Date | Timestamp)
        | (Add | Sub, Date, Time(_))
        | (Add, Time(_), Date) => Some(Timestamp),
        (Add | Sub, Timestamptz, Interval)
        | (Add, Interval, Timestamptz)
        | (Add, Date, Timetz(_))
        | (Add, Timetz(_), Date) => Some(Timestamptz),
        (Add | Sub, Time(_), Interval) | (Add, Interval, Time(_)) => Some(Time(6)),
        (Add | Sub, Timetz(_), Interval) | (Add, Interval, Timetz(_)) => Some(Timetz(6)),
        (_, LType::Real, LType::Real) => Some(LType::Real),
        (_, a, b) if (a.is_float() || b.is_float()) && is_numeric(a) && is_numeric(b) => {
            Some(Double)
        }
        (Sub, Date, Date) => Some(LType::Int4),
        (_, t, Unknown) | (_, Unknown, t) if is_numeric(t) => Some(t),
        (_, a, b) if a.is_integer() && b.is_integer() => Some(a.wider(b)),
        (_, a, b) if is_numeric(a) && is_numeric(b) => Some(Numeric),
        _ => None,
    }
}
