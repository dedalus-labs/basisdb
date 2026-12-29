//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL uses one ordered key representation for both float widths. A REAL
//! is rounded to binary32 at every typed boundary and stored losslessly in
//! the common binary64 carrier. Equality, hashing and ordering must agree
//! on NaN payloads and signed zero.

use crate::SqlError;
use crate::logical::{ArithOp, LType};
use crate::rows::RowError;
use basisdb_mvcc::OrderedF64;

pub(crate) fn ordered(value: f64) -> OrderedF64 {
    let value = if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    };
    OrderedF64::new(value)
}

#[expect(clippy::cast_possible_truncation, reason = "REAL narrows to IEEE binary32")]
pub(crate) fn real(value: f64) -> Result<f32, SqlError> {
    let result = value as f32;
    if value.is_finite() && (result.is_infinite() || result == 0.0 && value != 0.0) {
        return Err(range(f64::from(result)));
    }
    Ok(result)
}

pub(crate) fn parse(source: &str, ty: LType) -> Result<OrderedF64, SqlError> {
    let text = source.trim();
    let invalid = || SqlError::Input { ty, text: source.to_owned() };
    // Parse directly at the requested precision. Converting a previously
    // rounded float8 to float4 can change which way halfway values round.
    let n = if ty == LType::Real {
        f64::from(text.parse::<f32>().map_err(|_| invalid())?)
    } else {
        text.parse::<f64>().map_err(|_| invalid())?
    };
    let significand = text.split(['e', 'E']).next().unwrap_or_default();
    if n.is_infinite()
        && !matches!(
            text.trim_start_matches(['+', '-']).to_ascii_lowercase().as_str(),
            "infinity" | "inf"
        )
        || n == 0.0 && significand.bytes().any(|b| matches!(b, b'1'..=b'9'))
    {
        return Err(SqlError::FloatInput { ty, text: source.to_owned() });
    }
    Ok(ordered(n))
}

pub(crate) fn range(value: f64) -> SqlError {
    SqlError::FloatRange(if value == 0.0 { "underflow" } else { "overflow" })
}

pub(crate) fn compute(op: ArithOp, lhs: f64, rhs: f64, ty: LType) -> Result<OrderedF64, RowError> {
    let n = match op {
        ArithOp::Add => lhs + rhs,
        ArithOp::Sub => lhs - rhs,
        ArithOp::Mul => lhs * rhs,
        ArithOp::Div if rhs == 0.0 && !lhs.is_nan() => return Err(RowError::DivisionByZero),
        ArithOp::Div => lhs / rhs,
    };
    if lhs.is_finite()
        && rhs.is_finite()
        && (n.is_infinite()
            || n == 0.0 && lhs != 0.0 && rhs != 0.0 && matches!(op, ArithOp::Div | ArithOp::Mul))
    {
        return Err(range(n).into());
    }
    let result = if ty == LType::Real { f64::from(real(n)?) } else { n };
    Ok(ordered(result))
}

pub(crate) fn text(value: f64, ty: LType) -> Result<String, SqlError> {
    if !value.is_finite() {
        return Ok(if value.is_nan() {
            "NaN"
        } else if value.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        }
        .into());
    }
    let threshold = if ty == LType::Real { 1e6 } else { 1e15 };
    let scientific = value != 0.0 && !(1e-4..threshold).contains(&value.abs());
    let value = if ty == LType::Real {
        let value = real(value)?;
        if scientific { format!("{value:e}") } else { value.to_string() }
    } else if scientific {
        format!("{value:e}")
    } else {
        value.to_string()
    };
    if let Some((mantissa, exponent)) = value.split_once('e') {
        let exponent = exponent.parse::<i32>().map_err(|_| SqlError::IntegerRange(ty))?;
        return Ok(format!("{mantissa}e{exponent:+03}"));
    }
    Ok(value)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "SQL integer conversion rounds to the declared IEEE precision"
)]
pub(crate) fn integer(n: i64, ty: LType) -> OrderedF64 {
    ordered(if ty == LType::Real { f64::from(n as f32) } else { n as f64 })
}

pub(crate) fn decimal(value: f64, ty: LType) -> Result<String, SqlError> {
    if !value.is_finite() {
        return text(value, ty);
    }
    // PostgreSQL numeric casts retain FLT_DIG or DBL_DIG significant digits.
    let digits = if ty == LType::Real { 5 } else { 14 };
    let decimal = format!("{value:.digits$e}")
        .parse::<bigdecimal::BigDecimal>()
        .map_err(|_| SqlError::IntegerRange(ty))?;
    Ok(decimal.normalized().to_plain_string())
}

/// SUM(real) rounds each step to real. AVG(real) widens before accumulation.
#[derive(Default)]
pub(crate) struct Total {
    sum: Option<OrderedF64>,
    count: u64,
}

impl Total {
    pub(crate) fn add(&mut self, value: OrderedF64, ty: LType) -> Result<(), RowError> {
        self.sum = Some(match self.sum {
            None => value,
            Some(sum) => compute(ArithOp::Add, sum.get(), value.get(), ty)?,
        });
        self.count += 1;
        Ok(())
    }

    #[expect(clippy::cast_precision_loss, reason = "the mean has double precision")]
    pub(crate) fn finish(self, average: bool) -> basisdb_mvcc::Value {
        let Some(sum) = self.sum else { return basisdb_mvcc::Value::Null };
        let result = if average { ordered(sum.get() / self.count as f64) } else { sum };
        basisdb_mvcc::Value::Float(result)
    }
}
