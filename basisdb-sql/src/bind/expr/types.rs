//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use crate::error::SqlError;
use crate::logical::{ArithOp, LType};

pub(super) fn is_numeric(ty: LType) -> bool {
    ty.is_integer() || ty == LType::Numeric
}

/// Whether two types compare: equal, both numeric, or one an untyped NULL.
pub(super) fn is_compatible(a: LType, b: LType) -> bool {
    a == b || a == LType::Unknown || b == LType::Unknown || (is_numeric(a) && is_numeric(b))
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
        (a, b) if a.is_integer() && b.is_integer() => Ok(wider(a, b)),
        (a, b) if is_numeric(a) && is_numeric(b) => Ok(LType::Numeric),
        (a, b) => {
            Err(SqlError::Operator { operator: clause.into(), operands: format!("{a} and {b}") })
        }
    }
}

/// The result of a binary operation on integers uses the wider operand.
fn wider(a: LType, b: LType) -> LType {
    if a == LType::Int || b == LType::Int {
        LType::Int
    } else if a == LType::Int4 || b == LType::Int4 {
        LType::Int4
    } else {
        LType::Int2
    }
}

pub(super) fn arith_type(op: ArithOp, l: LType, r: LType) -> Option<LType> {
    use LType::{Interval, Numeric, Timestamptz, Unknown};
    match (op, l, r) {
        (_, t, Unknown) | (_, Unknown, t) if is_numeric(t) => Some(t),
        (_, a, b) if a.is_integer() && b.is_integer() => Some(wider(a, b)),
        (_, a, b) if is_numeric(a) && is_numeric(b) => Some(Numeric),
        (ArithOp::Add | ArithOp::Sub, Timestamptz, Interval)
        | (ArithOp::Add, Interval, Timestamptz) => Some(Timestamptz),
        (ArithOp::Sub, Timestamptz, Timestamptz) => Some(Interval),
        (ArithOp::Mul, Interval, n) | (ArithOp::Mul, n, Interval) if is_numeric(n) => {
            Some(Interval)
        }
        _ => None,
    }
}
