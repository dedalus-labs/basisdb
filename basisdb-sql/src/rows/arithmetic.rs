//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Arithmetic dispatch uses logical types because dates, integers and timestamps share storage.
use super::{RowError, numeric};
use crate::interval::{self, Interval};
use crate::logical::{ArithOp, LType};
use basisdb_mvcc::Value;

pub(super) fn compute(
    op: ArithOp,
    lhs: (&Value, LType),
    rhs: (&Value, LType),
    ty: LType,
) -> Result<Value, RowError> {
    if lhs.0 == &Value::Null || rhs.0 == &Value::Null {
        return Ok(Value::Null);
    }
    if matches!(lhs.1, LType::Interval) || matches!(rhs.1, LType::Interval) || ty == LType::Interval
    {
        return duration(op, lhs, rhs);
    }
    if matches!(ty, LType::Timestamp | LType::Timestamptz) {
        let (Value::Int(day), clock) =
            (if lhs.1 == LType::Date { (lhs.0, rhs.0) } else { (rhs.0, lhs.0) })
        else {
            return Err(RowError::Corrupt("expected date".into()));
        };
        let instant = match clock {
            Value::Int(clock) => crate::temporal::combine_date_time(
                *day,
                if op == ArithOp::Sub { -*clock } else { *clock },
            ),
            Value::Bytes(raw) => {
                crate::temporal::ZonedTime::decode(raw).and_then(|t| t.at_date(*day))
            }
            _ => return Err(RowError::Corrupt("expected clock".into())),
        };
        return Ok(Value::Int(instant.map_err(crate::SqlError::from)?));
    }
    if ty == LType::Numeric {
        return decimal(op, lhs.0, rhs.0);
    }
    if ty.is_float() {
        return Ok(Value::Float(crate::float::compute(op, float(lhs.0)?, float(rhs.0)?, ty)?));
    }
    let (&Value::Int(x), &Value::Int(y)) = (lhs.0, rhs.0) else {
        return Err(RowError::Unsupported("non-integer arithmetic".into()));
    };
    if lhs.1 == LType::Date
        && (!crate::temporal::finite_date(x) || !crate::temporal::finite_date(y))
    {
        return Err(RowError::Overflow("cannot subtract infinite dates".into()));
    }
    let n = match op {
        ArithOp::Add => x.checked_add(y),
        ArithOp::Sub => x.checked_sub(y),
        ArithOp::Mul => x.checked_mul(y),
        ArithOp::Div if y == 0 => return Err(RowError::DivisionByZero),
        ArithOp::Div => x.checked_div(y),
    }
    .ok_or(crate::SqlError::IntegerRange(ty))?;
    ty.check_integer(n)?;
    Ok(Value::Int(n))
}

pub(super) fn power(base: &Value, exponent: &Value) -> Result<Value, RowError> {
    let (x, y) = (float(base)?, float(exponent)?);
    if x == 0.0 && y < 0.0 {
        return Err(RowError::InvalidPower("zero raised to a negative power is undefined"));
    }
    if x < 0.0 && y.is_finite() && y.fract() != 0.0 {
        return Err(RowError::InvalidPower(
            "a negative number raised to a non-integer power yields a complex result",
        ));
    }
    let result = x.powf(y);
    if x.is_finite() && y.is_finite() && (result.is_infinite() || (result == 0.0 && x != 0.0)) {
        return Err(crate::float::range(result).into());
    }
    Ok(Value::Float(crate::float::ordered(result)))
}

#[expect(clippy::cast_precision_loss, reason = "SQL integer to double precision conversion")]
pub(crate) fn float(n: &Value) -> Result<f64, RowError> {
    match n {
        Value::Int(n) => Ok(*n as f64),
        Value::Float(n) => Ok(n.get()),
        Value::Str(s) => s.parse().map_err(|_| RowError::Overflow("double precision".into())),
        _ => Err(RowError::Corrupt("invalid numeric operand".into())),
    }
}

fn duration(op: ArithOp, left: (&Value, LType), right: (&Value, LType)) -> Result<Value, RowError> {
    use ArithOp::{Add, Div, Mul, Sub};
    use LType::Interval as Span;
    use Value::{Bytes, Int};
    let result = match (op, left, right) {
        (Add, (Bytes(lhs), Span), (Bytes(rhs), Span)) => {
            Interval::decode(lhs)?.add(Interval::decode(rhs)?)?
        }
        (Sub, (Bytes(lhs), Span), (Bytes(rhs), Span)) => {
            Interval::decode(lhs)?.sub(Interval::decode(rhs)?)?
        }
        (Sub, (Int(lhs), LType::Time(_)), (Int(rhs), LType::Time(_))) => Interval {
            micros: lhs.checked_sub(*rhs).ok_or(interval::IntervalError::Overflow)?,
            ..Interval::default()
        },
        (Sub, (Int(lhs), _), (Int(rhs), _)) => interval::difference(*lhs, *rhs)?,
        (Mul, (Bytes(raw), Span), (factor, _)) | (Mul, (factor, _), (Bytes(raw), Span)) => {
            Interval::decode(raw)?.mul(float(factor)?)?
        }
        (Div, (Bytes(raw), Span), (divisor, _)) => Interval::decode(raw)?.div(float(divisor)?)?,
        (Add | Sub, instant, (Bytes(raw), Span)) | (Add, (Bytes(raw), Span), instant) => {
            return shift(instant, Interval::decode(raw)?, op == Sub);
        }
        _ => return Err(RowError::Unsupported("interval arithmetic".into())),
    };
    Ok(Bytes(result.encode()))
}

fn shift((value, ty): (&Value, LType), delta: Interval, subtract: bool) -> Result<Value, RowError> {
    use crate::temporal::{ZonedTime, date_to_timestamp};
    let clock =
        |time| if subtract { delta.subtract_from_time(time) } else { delta.add_to_time(time) };
    match (value, ty.base()) {
        (Value::Int(t), LType::Time(_)) => Ok(Value::Int(clock(*t)?)),
        (Value::Bytes(raw), LType::Timetz(_)) => {
            let source = ZonedTime::decode(raw).map_err(crate::SqlError::from)?;
            let shifted =
                source.with_clock(clock(source.clock())?).map_err(crate::SqlError::from)?;
            Ok(Value::Bytes(shifted.encode()))
        }
        (Value::Int(t), base @ (LType::Date | LType::Timestamp | LType::Timestamptz)) => {
            let ts = if base == LType::Date {
                date_to_timestamp(*t).map_err(crate::SqlError::from)?
            } else {
                *t
            };
            let zone = (base == LType::Timestamptz).then(|| crate::settings::current().zone);
            let delta = if subtract { delta.neg()? } else { delta };
            Ok(Value::Int(interval::add_to_timestamp(ts, delta, zone.as_deref())?))
        }
        _ => Err(RowError::Corrupt("expected a temporal value".into())),
    }
}

fn decimal(op: ArithOp, lhs: &Value, rhs: &Value) -> Result<Value, RowError> {
    let x = numeric::decimal(lhs)?;
    let y = numeric::decimal(rhs)?;
    let n = match op {
        ArithOp::Add => x + y,
        ArithOp::Sub => x - y,
        ArithOp::Mul => x * y,
        ArithOp::Div => numeric::divide(&x, &y)?,
    };
    Ok(Value::Str(n.to_plain_string()))
}

/// PostgreSQL treats known periods as half open, except that two equal
/// endpoints denote a single instant. An unknown end can still establish
/// overlap if the other period contains the known start.
pub(super) fn overlaps(
    ty: LType,
    args: &[crate::logical::LExpr],
    values: &[Value],
) -> Result<Value, RowError> {
    let ([_, end1, _, end2], [left, right, other, last]) = (args, values) else {
        return Err(RowError::Corrupt("OVERLAPS requires two periods".into()));
    };
    let compare = |a: &Value, b: &Value| numeric::compare(a, ty, b, ty);
    let period = |start: &Value, end: &Value, bound: LType| {
        let end = if bound == LType::Interval {
            compute(ArithOp::Add, (start, ty), (end, bound), ty)?
        } else {
            end.clone()
        };
        let reversed =
            *start == Value::Null || (end != Value::Null && compare(start, &end)?.is_gt());
        Ok::<_, RowError>(if reversed { (end, start.clone()) } else { (start.clone(), end) })
    };
    let mut first = period(left, right, end1.ty())?;
    let mut second = period(other, last, end2.ty())?;
    if first.0 == Value::Null || second.0 == Value::Null {
        return Ok(Value::Null);
    }
    let starts = compare(&first.0, &second.0)?;
    if starts.is_gt() {
        std::mem::swap(&mut first, &mut second);
    }
    if first.1 == Value::Null {
        return Ok(Value::Null);
    }
    if !starts.is_eq() && compare(&second.0, &first.1)?.is_lt() {
        return Ok(Value::Bool(true));
    }
    if second.1 == Value::Null {
        return Ok(Value::Null);
    }
    Ok(Value::Bool(starts.is_eq()))
}
