//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bind the supported timestamp and interval literals.

use sqlparser::ast::{DataType, Expr, Interval, TimezoneInfo, TypedString, Value};

use crate::error::{SqlError, unsupported};
use crate::logical::{ArithOp, LExpr, LType};

pub(super) fn bind_epoch(typed: &TypedString) -> Result<LExpr, SqlError> {
    let TypedString { data_type, value, uses_odbc_syntax } = typed;
    let timestamptz = matches!(
        data_type,
        DataType::Timestamp(None, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz)
    );
    match &value.value {
        Value::SingleQuotedString(s) if timestamptz && !uses_odbc_syntax && s == "epoch" => {
            Ok(LExpr::Epoch)
        }
        _ => Err(unsupported(format!("the literal {typed}"))),
    }
}

pub(super) fn bind_interval(interval: &Interval) -> Result<LExpr, SqlError> {
    let Expr::Value(value) = interval.value.as_ref() else {
        return Err(unsupported(format!("the interval {interval}")));
    };
    let Value::SingleQuotedString(text) = &value.value else {
        return Err(unsupported(format!("the interval {interval}")));
    };
    let leading = interval.leading_field.as_ref().map(ToString::to_string);
    let trailing = interval.last_field.as_ref().map(ToString::to_string);
    let precision = interval
        .fractional_seconds_precision
        .or(interval.leading_precision)
        .map(|p| u8::try_from(p).map_err(|_| unsupported("interval precision")))
        .transpose()?;
    let span = crate::interval::Interval::parse_with(
        text,
        crate::settings::current().intervals,
        leading.as_deref(),
        trailing.as_deref(),
        precision,
    )
    .map_err(|e| SqlError::from(e).at(value.span.start))?;
    if span.days == 0 && span.months == 0 {
        return Ok(LExpr::IntervalMicros(span.micros));
    }
    Ok(LExpr::Typed {
        value: crate::logical::Literal::Bytes(span.encode()),
        ty: crate::logical::LType::Interval,
    })
}

/// The numeric operand of an interval scale operation is double precision.
/// Only an untyped literal may acquire that type implicitly.
pub(super) fn factors(
    op: ArithOp,
    (left, lhs): (LExpr, &Expr),
    (right, rhs): (LExpr, &Expr),
) -> Result<(LExpr, LExpr), SqlError> {
    match (op, left.ty(), right.ty()) {
        (ArithOp::Mul | ArithOp::Div, LType::Interval, LType::Text) => {
            Ok((left, super::input::implicit(right, LType::Double, rhs)?))
        }
        (ArithOp::Mul, LType::Text, LType::Interval) => {
            Ok((super::input::implicit(left, LType::Double, lhs)?, right))
        }
        _ => Ok((left, right)),
    }
}

pub(super) fn check_clock_operator(
    op: &sqlparser::ast::BinaryOperator,
    left: LType,
    right: LType,
) -> Result<(), SqlError> {
    use sqlparser::ast::BinaryOperator::{Minus, Plus};
    match (op, left, right) {
        (Plus, LType::Time(_), LType::Time(_)) => Err(SqlError::AmbiguousOperator(
            "time without time zone + time without time zone".into(),
        )),
        (Plus, LType::Timetz(_), LType::Timetz(_)) => {
            Err(SqlError::MissingOperator("time with time zone + time with time zone".into()))
        }
        (Minus, LType::Date, LType::Timetz(_)) => {
            Err(SqlError::MissingOperator("date - time with time zone".into()))
        }
        _ => Ok(()),
    }
}

impl super::Exprs<'_> {
    /// Bind each endpoint once. An interval as the second field denotes
    /// elapsed time from the first field, not an independent endpoint.
    pub(super) fn overlaps(&mut self, left: &Expr, right: &Expr) -> Result<LExpr, SqlError> {
        fn pair(expr: &Expr) -> Result<[&Expr; 2], SqlError> {
            if let Expr::Tuple(items) = expr
                && let [start, end] = items.as_slice()
            {
                return Ok([start, end]);
            }
            Err(unsupported("OVERLAPS requires two pairs of endpoints"))
        }
        use LType::{Date, Interval as Span, Time, Timestamp, Timestamptz, Timetz};
        let mut bound = Vec::with_capacity(4);
        let mut target = None;
        for field in pair(left)?.into_iter().chain(pair(right)?) {
            let value = self.bind(field)?;
            match value.ty().base() {
                Date | Timestamp => {
                    target.get_or_insert(Timestamp);
                }
                ty @ (Timestamptz | Time(_) | Timetz(_)) => {
                    target.get_or_insert(ty);
                }
                _ => {}
            }
            bound.push((value, field));
        }
        let ty = target.ok_or_else(|| unsupported("OVERLAPS without a temporal endpoint"))?;
        let mut args = Vec::with_capacity(4);
        for (i, (value, field)) in bound.into_iter().enumerate() {
            let value = super::input::implicit(value, ty, field)?;
            let value = match value.ty() {
                current if current.is_calendar() && ty.is_calendar() && current.base() != ty => {
                    LExpr::Cast { expr: Box::new(value), ty }
                }
                Span if i % 2 == 1 => value,
                other if super::types::is_compatible(other, ty) => value,
                other => return Err(unsupported(format!("OVERLAPS over {ty} and {other}"))),
            };
            args.push(value);
        }
        Ok(LExpr::Call { function: crate::logical::Function::Overlaps(ty), args })
    }
}
