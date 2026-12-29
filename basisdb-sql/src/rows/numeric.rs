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

/// Structural equality can serve as a hash key exactly when the two
/// operands use the same lossless encoding of SQL equality.
pub(super) fn binary_equality(a: LType, b: LType) -> bool {
    if a.is_integer() && b.is_integer() {
        return true;
    }
    a.base() == b.base() && !matches!(a, LType::Numeric | LType::Interval | LType::Timetz(_))
}

pub(super) fn compare(a: &Value, at: LType, b: &Value, bt: LType) -> Result<Ordering, RowError> {
    if at.is_calendar()
        && bt.is_calendar()
        && let (Value::Int(left), Value::Int(right)) = (a, b)
    {
        use crate::temporal::epoch::{date_key, local_key, timestamp_key};
        let zoned = at.base() == LType::Timestamptz || bt.base() == LType::Timestamptz;
        let key = |value, ty: LType| {
            let civil = if ty == LType::Date { date_key(value) } else { timestamp_key(value) };
            if zoned && ty.base() != LType::Timestamptz {
                local_key(civil, &crate::settings::current().zone).map_err(crate::SqlError::from)
            } else {
                Ok(civil)
            }
        };
        return Ok(key(*left, at)?.cmp(&key(*right, bt)?));
    }
    if at == LType::Interval && bt == LType::Interval {
        let (Value::Bytes(a), Value::Bytes(b)) = (a, b) else {
            return Err(RowError::Corrupt("expected intervals".into()));
        };
        return Ok(
            crate::interval::Interval::decode(a)?.cmp(&crate::interval::Interval::decode(b)?)
        );
    }
    if at.is_float() || bt.is_float() {
        let lhs = crate::float::ordered(super::arithmetic::float(a)?);
        let rhs = crate::float::ordered(super::arithmetic::float(b)?);
        return Ok(lhs.cmp(&rhs));
    }
    if at == LType::Numeric || bt == LType::Numeric {
        return Ok(decimal(a)?.cmp(&decimal(b)?));
    }
    Ok(a.cmp(b))
}

/// PostgreSQL estimates the quotient's weight using the first nonzero
/// base-10000 digit. Zero has weight zero regardless of its display scale.
fn leading(value: &BigDecimal) -> Result<(i64, BigInt), RowError> {
    if *value == 0 {
        return Ok((0, BigInt::from(0)));
    }
    let digits = i64::try_from(value.digits()).map_err(|_| RowError::Limit("decimal digits"))?;
    let weight = (digits - value.fractional_digit_count() - 1).div_euclid(4);
    let (first, _) = value.abs().with_scale(-4 * weight).into_bigint_and_exponent();
    Ok((weight, first))
}

/// Keep at least 16 significant digits and each operand's display scale,
/// subject to PostgreSQL's 1000-place limit. Round the exact ratio once.
pub(super) fn divide(lhs: &BigDecimal, rhs: &BigDecimal) -> Result<BigDecimal, RowError> {
    if *rhs == 0 {
        return Err(RowError::DivisionByZero);
    }
    let (lw, ld) = leading(lhs)?;
    let (rw, rd) = leading(rhs)?;
    let weight = lw - rw - i64::from(ld <= rd);
    let scale = lhs.fractional_digit_count().max(rhs.fractional_digit_count());
    let places = (16 - 4 * weight).max(scale).clamp(0, 1000);
    let (x, _) = lhs.with_scale(scale + places).into_bigint_and_exponent();
    let (y, _) = rhs.with_scale(scale).into_bigint_and_exponent();
    let magnitude = (x.magnitude() + (y.magnitude() >> 1usize)) / y.magnitude();
    let units = BigInt::from_biguint(x.sign() * y.sign(), magnitude);
    let result = BigDecimal::new(units, places);
    if i128::from(result.digits()) - i128::from(places) > 131_072 {
        return Err(crate::SqlError::IntegerRange(LType::Numeric).into());
    }
    Ok(result)
}

pub(super) fn average(total: i128, count: u64) -> Result<Value, RowError> {
    if count == 0 {
        return Ok(Value::Null);
    }
    let mean = divide(&BigDecimal::from(total), &BigDecimal::from(count))?;
    Ok(Value::Str(mean.to_plain_string()))
}

/// Keys discard numeric display scale while output retains it.
pub(super) fn identity(value: Value, ty: LType) -> Result<Value, RowError> {
    if ty == LType::Interval
        && let Value::Bytes(raw) = &value
    {
        let key = crate::interval::Interval::decode(raw)?.key();
        return Ok(Value::Bytes(key.to_be_bytes().to_vec()));
    }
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
