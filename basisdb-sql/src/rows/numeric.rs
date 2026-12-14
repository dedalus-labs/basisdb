//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The row engine carries transient decimals as NUMERIC text. Decimal
//! operations and comparisons must never use the byte order of that text.

use super::RowError;
use crate::logical::LType;
use basisdb_mvcc::Value;
use bigdecimal::{BigDecimal, num_bigint::BigInt};
use std::cmp::Ordering;

pub(super) fn decimal(v: &Value) -> Result<BigDecimal, RowError> {
    match v {
        Value::Int(n) => Ok(BigDecimal::from(*n)),
        Value::Str(s) => s.parse().map_err(|_| RowError::Corrupt("invalid NUMERIC result".into())),
        _ => Err(RowError::Corrupt("expected a number".into())),
    }
}

pub(super) fn compare(a: &Value, at: LType, b: &Value, bt: LType) -> Result<Ordering, RowError> {
    if at == LType::Numeric || bt == LType::Numeric {
        return Ok(decimal(a)?.cmp(&decimal(b)?));
    }
    Ok(a.cmp(b))
}

fn leading(mut n: u128) -> (u32, u128) {
    let mut weight = 0;
    while n >= 10_000 {
        weight += 1;
        n /= 10_000;
    }
    (weight, n)
}
// Division estimates its display scale from the leading base-10000 digits.
// Keep at least 16 significant digits and round ties away from zero once.
pub(super) fn average(total: i128, count: u64) -> Value {
    if count == 0 {
        return Value::Null;
    }
    let (sw, sd) = leading(total.unsigned_abs());
    let (cw, cd) = leading(u128::from(count));
    let scale = 4 * (4 + cw + u32::from(sd <= cd)).saturating_sub(sw);
    let shifted = BigInt::from(total.unsigned_abs()) * BigInt::from(10u8).pow(scale);
    let units = (shifted + count / 2) / count;
    let signed = if total < 0 { -units } else { units };
    Value::Str(BigDecimal::new(signed, i64::from(scale)).to_plain_string())
}

/// Keys discard numeric display scale while output retains it.
pub(super) fn identity(value: Value, ty: LType) -> Result<Value, RowError> {
    if ty == LType::Numeric && value != Value::Null {
        return Ok(Value::Str(decimal(&value)?.normalized().to_plain_string()));
    }
    Ok(value)
}

pub(super) fn key(
    row: &[Value],
    types: impl Iterator<Item = LType>,
) -> Result<Vec<Value>, RowError> {
    row.iter().zip(types).map(|(v, t)| identity(v.clone(), t)).collect()
}
