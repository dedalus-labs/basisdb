//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The spec comparison model uses cross-products of exact rational numbers.

use std::cmp::Ordering;

use basisdb_mvcc::Value;
use num_bigint::BigInt;

enum Number {
    NegativeInfinity,
    Finite(BigInt, BigInt),
    PositiveInfinity,
    Nan,
}

impl Number {
    fn of(value: &Value) -> Option<Self> {
        let one = BigInt::from(1);
        Some(match value {
            Value::Int(n) => Self::Finite(BigInt::from(*n), one),
            Value::Decimal(decimal) => {
                let coefficient = decimal
                    .coefficient()
                    .parse::<BigInt>()
                    .expect("a validated decimal coefficient");
                // Tests of this oracle draw scales small enough to materialize the power.
                let power = BigInt::from(10).pow(
                    u32::try_from(decimal.scale().unsigned_abs()).expect("a bounded test scale"),
                );
                if decimal.scale() < 0 {
                    Self::Finite(coefficient * power, one)
                } else {
                    Self::Finite(coefficient, power)
                }
            }
            Value::Float(float) => {
                let float = float.get();
                if float.is_nan() {
                    return Some(Self::Nan);
                }
                if float.is_infinite() {
                    return Some(if float.is_sign_negative() {
                        Self::NegativeInfinity
                    } else {
                        Self::PositiveInfinity
                    });
                }
                let bits = float.to_bits();
                let exponent =
                    i32::try_from((bits >> 52) & 0x7ff).expect("an 11-bit exponent fits i32");
                let fraction = bits & ((1 << 52) - 1);
                let mut numerator =
                    BigInt::from(if exponent == 0 { fraction } else { fraction + (1 << 52) });
                if float.is_sign_negative() {
                    numerator = -numerator;
                }
                let shift = exponent.max(1) - 1075;
                if shift >= 0 {
                    Self::Finite(numerator << shift.unsigned_abs(), one)
                } else {
                    Self::Finite(numerator, one << shift.unsigned_abs())
                }
            }
            _ => return None,
        })
    }

    fn rank(&self) -> u8 {
        match self {
            Self::NegativeInfinity => 0,
            Self::Finite(..) => 1,
            Self::PositiveInfinity => 2,
            Self::Nan => 3,
        }
    }
}

pub(crate) fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (Number::of(a), Number::of(b)) {
        (Some(Number::Finite(an, ad)), Some(Number::Finite(bn, bd))) => {
            Some((an * bd).cmp(&(bn * ad)))
        }
        (Some(a), Some(b)) => Some(a.rank().cmp(&b.rank())),
        _ => match (a, b) {
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
            (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        },
    }
}
