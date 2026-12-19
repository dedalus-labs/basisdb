//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Choose a conversion while the original token and its location are available.
use super::{Exprs, boolean, is_numeric, temporal};
use crate::error::{SqlError, unsupported};
use crate::input;
use crate::logical::{LExpr, LType, Literal};
use sqlparser::ast::{DataType, Expr, Spanned, TypedString, Value};

pub(super) fn typed(t: &TypedString) -> Result<LExpr, SqlError> {
    let Value::SingleQuotedString(text) = &t.value.value else {
        return Err(unsupported(format!("typed literal {t}")));
    };
    let ty = input::data_type(&t.data_type)?;
    if ty == LType::Timestamptz && text == "epoch" {
        return temporal::bind_epoch(t);
    }
    input::constant(text, ty).map_err(|e| e.at(t.value.span.start))
}

impl Exprs<'_> {
    pub(super) fn cast(&mut self, operand: &Expr, data: &DataType) -> Result<LExpr, SqlError> {
        if let Some(expr) = self.pg_cast(operand, data)? {
            return Ok(expr);
        }
        if let DataType::Interval { fields, precision } = data
            && (fields.is_some() || precision.is_some())
        {
            use sqlparser::ast::IntervalFields as Field;
            let field = fields.map(|field| match field {
                Field::Year => "year",
                Field::YearToMonth | Field::Month => "month",
                Field::Day => "day",
                Field::Hour | Field::DayToHour => "hour",
                Field::Minute | Field::DayToMinute | Field::HourToMinute => "minute",
                Field::Second
                | Field::DayToSecond
                | Field::HourToSecond
                | Field::MinuteToSecond => "second",
            });
            let precision = precision
                .map(|n| u8::try_from(n).map_err(|_| unsupported("interval precision")))
                .transpose()?;
            if let Expr::Value(v) = operand
                && let Value::SingleQuotedString(text) = &v.value
            {
                let leading = matches!(fields, Some(Field::MinuteToSecond)).then_some("minute");
                let interval = crate::interval::Interval::parse_with(
                    text,
                    crate::settings::current().intervals,
                    leading,
                    field,
                    precision,
                )
                .map_err(|e| SqlError::from(e).at(v.span.start))?;
                return Ok(LExpr::Typed {
                    value: Literal::Bytes(interval.encode()),
                    ty: LType::Interval,
                });
            }
            let expr = self.cast(operand, &DataType::Interval { fields: None, precision: None })?;
            let function = crate::logical::Function::QualifyInterval { field, precision };
            return Ok(LExpr::Call { function, args: vec![expr] });
        }
        let ty = input::data_type(data)?;
        let expr = self.bind_as(operand, ty)?;
        if let LExpr::Lit(Literal::Text(text)) = &expr {
            return input::constant(text, ty).map_err(|e| e.at(operand.span().start));
        }
        if expr == LExpr::Lit(Literal::Null) {
            return Ok(LExpr::Typed { value: Literal::Null, ty });
        }
        let from = expr.ty();
        if ty == LType::Int && (from.is_integer() || matches!(from, LType::Numeric | LType::Text)) {
            return Ok(LExpr::CastInt(Box::new(expr)));
        }
        if from == ty {
            return Ok(expr);
        }
        validate_cast(from, ty, operand)?;
        Ok(LExpr::Cast { expr: Box::new(expr), ty })
    }

    /// IS TRUE/FALSE is two-valued even if the operand is null.
    pub(super) fn truth(&mut self, arg: &Expr, test: &Expr) -> Result<LExpr, SqlError> {
        let expr = self.bind_as(arg, LType::Bool)?;
        boolean("IS", &expr)?;
        let negated =
            matches!(test, Expr::IsNotTrue(_) | Expr::IsNotFalse(_) | Expr::IsNotUnknown(_));
        if matches!(test, Expr::IsUnknown(_) | Expr::IsNotUnknown(_)) {
            return Ok(LExpr::IsNull { expr: Box::new(expr), negated });
        }
        let value = if matches!(test, Expr::IsFalse(_) | Expr::IsNotFalse(_)) {
            LExpr::Not(Box::new(expr))
        } else {
            expr
        };
        let yes = LExpr::Coalesce {
            items: vec![value, LExpr::Lit(Literal::Bool(false))],
            ty: LType::Bool,
        };
        Ok(if negated { LExpr::Not(Box::new(yes)) } else { yes })
    }
}

/// A valid conversion keeps both operand types until evaluation. Diagnose
/// known incompatible types separately from unimplemented conversions.
fn validate_cast(from: LType, ty: LType, operand: &Expr) -> Result<(), SqlError> {
    let valid = match (from.base(), ty.base()) {
        (
            LType::Timestamp | LType::Timestamptz,
            LType::Timestamp | LType::Timestamptz | LType::Date | LType::Time(_),
        )
        | (LType::Timestamptz, LType::Timetz(_))
        | (LType::Date, LType::Timestamp | LType::Timestamptz)
        | (LType::Time(_), LType::Interval)
        | (LType::Interval, LType::Time(_))
        | (LType::Oid, LType::Int4 | LType::Int | LType::Text)
        | (LType::Int2 | LType::Int4 | LType::Int, LType::Oid)
        | (LType::Array(_), LType::Text)
        | (LType::Bytea, LType::Uuid)
        | (LType::Uuid, LType::Bytea)
        | (LType::Text, _)
        | (LType::Time(_) | LType::Timetz(_), LType::Time(_) | LType::Timetz(_))
        | (LType::Bool, LType::Int4)
        | (LType::Int4, LType::Bool) => true,
        (t, LType::Text) => {
            t.is_integer()
                || t.is_float()
                || matches!(
                    t,
                    LType::Bool | LType::Uuid | LType::Time(_) | LType::Timetz(_) | LType::Date
                )
        }
        (a, b) => is_numeric(a) && is_numeric(b),
    };
    if !valid {
        let (source, target) = match (from, ty) {
            (LType::Oid, LType::Int2) => ("oid", "smallint"),
            (LType::Timetz(_), LType::Interval) => ("time with time zone", "interval"),
            (LType::Interval, LType::Timetz(_)) => ("interval", "time with time zone"),
            _ => return Err(unsupported(format!("casting {from} to {ty}"))),
        };
        return Err(SqlError::InvalidCast { from: source, to: target }.at(operand.span().start));
    }
    Ok(())
}

pub(super) fn implicit(expr: LExpr, ty: LType, source: &Expr) -> Result<LExpr, SqlError> {
    if ty == LType::Oid && expr.ty().is_integer() {
        return Ok(LExpr::Cast { expr: Box::new(expr), ty });
    }
    if let (LType::Array(element), LExpr::Lit(Literal::Text(text))) = (ty, &expr) {
        return super::pg::array_input(text, element);
    }
    if ty.is_float() {
        match &expr {
            LExpr::Lit(Literal::Text(s)) => return input::constant(s, ty),
            // A numeric constant compared to REAL has double precision.
            LExpr::Lit(Literal::Decimal(s)) => return input::constant(s, LType::Double),
            LExpr::Lit(Literal::Int(i)) => {
                return Ok(LExpr::Lit(Literal::Float(crate::float::integer(*i, LType::Double))));
            }
            _ => {}
        }
    }
    if let LExpr::Lit(Literal::Text(s)) = &expr
        && (ty.is_integer() || ty == LType::Oid)
    {
        return input::constant(s, ty).map_err(|e| e.at(source.span().start));
    }
    if let LExpr::Lit(Literal::Text(s)) = &expr
        && matches!(
            ty.base(),
            LType::Timestamp
                | LType::Timestamptz
                | LType::Interval
                | LType::Time(_)
                | LType::Timetz(_)
                | LType::Date
                | LType::Uuid
                | LType::Bool
                | LType::Bit(_)
                | LType::VarBit(_)
        )
    {
        // Comparison operands retain their precision even when a stored
        // column rounds assigned values to a coarser declared precision.
        let input_ty = match ty.base() {
            LType::Time(_) => LType::Time(6),
            LType::Timetz(_) => LType::Timetz(6),
            other => other,
        };
        return input::constant(s, input_ty).map_err(|e| e.at(source.span().start));
    }
    Ok(expr)
}
