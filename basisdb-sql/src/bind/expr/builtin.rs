//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Validate function signatures before attaching a scalar call to a plan.
use sqlparser::ast::{Expr, FunctionArgExpr, Value};

use super::{Exprs, input};
use crate::error::{SqlError, unsupported};
use crate::logical::{Function, LExpr, LType, Literal};

impl Exprs<'_> {
    pub(in crate::bind) fn builtin(
        &mut self,
        name: &str,
        args: &[&FunctionArgExpr],
    ) -> Result<Option<LExpr>, SqlError> {
        use FunctionArgExpr::Expr as Arg;
        let (function, args) = match (name, args) {
            ("gcd" | "lcm" | "mod", [Arg(a), Arg(b)]) => {
                let left = self.integer(a)?;
                let right = self.integer(b)?;
                let mut ty = super::unify("integer arithmetic", left.ty(), right.ty())?;
                if ty == LType::Unknown || (ty == LType::Int2 && name != "mod") {
                    ty = LType::Int4;
                }
                let function = match name {
                    "gcd" => Function::Gcd(ty),
                    "lcm" => Function::Lcm(ty),
                    _ => Function::Modulo(ty),
                };
                (function, vec![left, right])
            }
            ("float4" | "float8", [Arg(value)]) => {
                let data = if name == "float4" {
                    sqlparser::ast::DataType::Float4
                } else {
                    sqlparser::ast::DataType::Float8
                };
                return self.cast(value, &data).map(Some);
            }
            ("float4send" | "float8send", [Arg(value)]) => {
                let ty = if name == "float4send" { LType::Real } else { LType::Double };
                (Function::FloatSend, vec![self.expected(value, ty)?])
            }
            ("power" | "pow", [Arg(base), Arg(exponent)]) => {
                return power((self.bind(base)?, base), (self.bind(exponent)?, exponent)).map(Some);
            }
            ("nullif", [Arg(left), Arg(right)]) => {
                let first = self.bind(left)?;
                let second = self.bind_as(right, first.ty())?;
                let first = input::implicit(first, second.ty(), left)?;
                let second = input::implicit(second, first.ty(), right)?;
                if !super::is_compatible(first.ty(), second.ty()) {
                    return Err(SqlError::Operator {
                        operator: "=".into(),
                        operands: format!("{} and {}", first.ty(), second.ty()),
                    });
                }
                (Function::NullIf(first.ty()), vec![first, second])
            }
            ("round", [Arg(arg)]) => {
                let e = self.bind(arg)?;
                if e.ty() != LType::Numeric && !e.ty().is_float() {
                    return Err(unsupported(format!("round({})", e.ty())));
                }
                (Function::Round(if e.ty().is_float() { LType::Double } else { e.ty() }), vec![e])
            }
            ("encode", [Arg(bytes), Arg(format)]) => (
                Function::Encode,
                vec![self.expected(bytes, LType::Bytea)?, self.expected(format, LType::Text)?],
            ),
            ("timestamptz", [Arg(date), Arg(time)]) => {
                let day = self.expected(date, LType::Date)?;
                let clock = self.bind(time)?;
                let clock = match clock.ty() {
                    LType::Time(_) => LExpr::Cast { expr: Box::new(clock), ty: LType::Timetz(6) },
                    LType::Timetz(_) => clock,
                    other => return Err(unsupported(format!("timestamptz(date, {other})"))),
                };
                return Ok(Some(LExpr::Arith {
                    op: crate::logical::ArithOp::Add,
                    left: Box::new(day),
                    right: Box::new(clock),
                    ty: LType::Timestamptz,
                }));
            }
            ("date", [Arg(expr)]) => {
                return self.cast(expr, &sqlparser::ast::DataType::Date).map(Some);
            }
            ("make_date", [Arg(a), Arg(b), Arg(c)]) => {
                (Function::MakeDate, vec![self.integer(a)?, self.integer(b)?, self.integer(c)?])
            }
            ("make_time", [Arg(a), Arg(b), Arg(c)]) => {
                (Function::MakeTime, vec![self.integer(a)?, self.integer(b)?, self.seconds(c)?])
            }
            (
                "make_timestamp",
                [Arg(year), Arg(month), Arg(day), Arg(hour), Arg(minute), Arg(second)],
            ) => (
                Function::MakeTimestamp,
                vec![
                    self.integer(year)?,
                    self.integer(month)?,
                    self.integer(day)?,
                    self.integer(hour)?,
                    self.integer(minute)?,
                    self.seconds(second)?,
                ],
            ),
            ("isfinite", [Arg(e)]) => {
                let arg = self.bind(e)?;
                if !matches!(
                    arg.ty(),
                    LType::Date | LType::Timestamp | LType::Timestamptz | LType::Interval
                ) {
                    return Err(unsupported(format!("isfinite({})", arg.ty())));
                }
                (Function::IsFinite, vec![arg])
            }
            ("pg_sleep", [Arg(seconds)]) => (Function::Sleep, vec![self.bind(seconds)?]),
            ("date_trunc", [Arg(unit), Arg(e)]) => return self.trunc(unit, e, None).map(Some),
            ("date_trunc", [Arg(unit), Arg(e), Arg(zone)]) => {
                return self.trunc(unit, e, Some(zone)).map(Some);
            }
            ("date_bin", [Arg(span), Arg(e), Arg(origin)]) => {
                let t = self.bind(e)?;
                let ty = t.ty().base();
                if !matches!(ty, LType::Timestamp | LType::Timestamptz) {
                    return Err(unsupported(format!("date_bin over {ty}")));
                }
                let width = self.expected(span, LType::Interval)?;
                let zero = self.expected(origin, ty)?;
                (Function::DateBin(ty), vec![width, t, zero])
            }
            ("age", [Arg(a), Arg(b)]) => {
                let first = self.bind(a)?;
                let last = self.expected(b, first.ty())?;
                (Function::Age, vec![first, last])
            }
            ("age", [Arg(a)]) => (Function::Age, vec![self.bind(a)?]),
            ("interval_hash", [Arg(a)]) => {
                (Function::IntervalHash, vec![self.expected(a, LType::Interval)?])
            }
            ("justify_days", [Arg(a)]) => {
                (Function::JustifyDays, vec![self.expected(a, LType::Interval)?])
            }
            ("justify_hours", [Arg(a)]) => {
                (Function::JustifyHours, vec![self.expected(a, LType::Interval)?])
            }
            ("justify_interval", [Arg(a)]) => {
                (Function::JustifyInterval, vec![self.expected(a, LType::Interval)?])
            }
            ("to_char", [Arg(a), Arg(p)]) => {
                (Function::ToChar, vec![self.bind(a)?, self.expected(p, LType::Text)?])
            }
            ("date_add" | "date_subtract", [Arg(value), Arg(span), rest @ ..])
                if rest.len() <= 1 =>
            {
                let mut args = vec![
                    self.expected(value, LType::Timestamptz)?,
                    self.expected(span, LType::Interval)?,
                ];
                if let [Arg(zone)] = rest {
                    args.push(self.expected(zone, LType::Text)?);
                }
                (Function::DateAdd { subtract: name == "date_subtract" }, args)
            }
            ("current_setting", [Arg(key)])
                if crate::input::string(key)?.eq_ignore_ascii_case("timezone") =>
            {
                (Function::SessionZone, Vec::new())
            }
            ("timezone", [Arg(value)]) => {
                let expr = self.bind(value)?;
                let ty = match expr.ty().base() {
                    LType::Time(_) | LType::Timetz(_) => LType::Timetz(6),
                    LType::Timestamp => LType::Timestamptz,
                    LType::Timestamptz => LType::Timestamp,
                    t => return Err(unsupported(format!("timezone({t})"))),
                };
                (
                    Function::Timezone(ty),
                    vec![LExpr::Call { function: Function::SessionZone, args: vec![] }, expr],
                )
            }
            ("timezone", [Arg(zone), Arg(value)]) => return self.timezone(zone, value).map(Some),
            (
                "make_timestamptz",
                [Arg(year), Arg(month), Arg(day), Arg(hour), Arg(minute), Arg(second), rest @ ..],
            ) if rest.len() <= 1 => {
                let mut args = vec![
                    self.integer(year)?,
                    self.integer(month)?,
                    self.integer(day)?,
                    self.integer(hour)?,
                    self.integer(minute)?,
                    self.seconds(second)?,
                ];
                if let [Arg(zone)] = rest {
                    args.push(self.expected(zone, LType::Text)?);
                }
                (Function::MakeTimestamptz, args)
            }
            ("gen_random_uuid" | "uuidv4", []) => (Function::UuidV4, vec![]),
            ("uuidv7", [Arg(i)]) => (Function::UuidV7, vec![self.expected(i, LType::Interval)?]),
            ("uuidv7", []) => (Function::UuidV7, vec![]),
            ("uuid_extract_version" | "uuid_extract_timestamp", [Arg(e)]) => {
                let arg = input::implicit(self.bind_as(e, LType::Uuid)?, LType::Uuid, e)?;
                if !matches!(arg.ty(), LType::Unknown | LType::Uuid) {
                    return Err(unsupported(format!("{name}({})", arg.ty())));
                }
                let op = if name == "uuid_extract_version" {
                    Function::UuidVersion
                } else {
                    Function::UuidTimestamp
                };
                (op, vec![arg])
            }
            _ => return Ok(None),
        };
        Ok(Some(LExpr::Call { function, args }))
    }

    fn integer(&mut self, e: &Expr) -> Result<LExpr, SqlError> {
        let value = self.bind_as(e, LType::Int4)?;
        if value.ty().is_integer() || value.ty() == LType::Unknown {
            return Ok(value);
        }
        Err(unsupported(format!("expected an integer, found {}", value.ty())))
    }

    fn seconds(&mut self, e: &Expr) -> Result<LExpr, SqlError> {
        if let Expr::Value(v) = e
            && let Value::Number(s, false) = &v.value
        {
            return Ok(LExpr::Typed { value: Literal::Text(s.clone()), ty: LType::Numeric });
        }
        self.integer(e)
    }
}

impl Exprs<'_> {
    fn expected(&mut self, expr: &Expr, target: LType) -> Result<LExpr, SqlError> {
        let bound = input::implicit(self.bind_as(expr, target)?, target, expr)?;
        if bound.ty().base() != target.base() && bound.ty() != LType::Unknown {
            return Err(unsupported(format!("expected {target}, found {}", bound.ty())));
        }
        Ok(bound)
    }

    fn trunc(&mut self, unit: &Expr, time: &Expr, zone: Option<&Expr>) -> Result<LExpr, SqlError> {
        let unit = self.expected(unit, LType::Text)?;
        let arg = self.bind(time)?;
        let ty = match arg.ty().base() {
            LType::Date | LType::Timestamptz => LType::Timestamptz,
            LType::Timestamp => LType::Timestamp,
            LType::Interval => LType::Interval,
            other => return Err(unsupported(format!("date_trunc over {other}"))),
        };
        let mut args = vec![unit, arg];
        if let Some(zone) = zone {
            if ty != LType::Timestamptz {
                return Err(unsupported("date_trunc with zone on local time"));
            }
            args.push(self.expected(zone, LType::Text)?);
        }
        Ok(LExpr::Call { function: Function::DateTrunc(ty), args })
    }

    pub(super) fn timezone(&mut self, zone: &Expr, time: &Expr) -> Result<LExpr, SqlError> {
        let zone = self.bind(zone)?;
        let arg = input::implicit(self.bind(time)?, LType::Timestamptz, time)?;
        if !matches!(zone.ty(), LType::Interval | LType::Text | LType::Unknown) {
            return Err(unsupported(format!("time zone of type {}", zone.ty())));
        }
        let ty = match arg.ty().base() {
            LType::Time(_) | LType::Timetz(_) => LType::Timetz(6),
            LType::Timestamp => LType::Timestamptz,
            LType::Timestamptz => LType::Timestamp,
            t => return Err(unsupported(format!("timezone over {t}"))),
        };
        Ok(LExpr::Call { function: Function::Timezone(ty), args: vec![zone, arg] })
    }
}

impl Exprs<'_> {
    /// Normalize positional and named notation into the seven formal slots.
    pub(super) fn make_interval(
        &mut self,
        args: &[sqlparser::ast::FunctionArg],
    ) -> Result<LExpr, SqlError> {
        use sqlparser::ast::{FunctionArg, FunctionArgOperator};
        const NAMES: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];
        let mut fields: [Option<LExpr>; 7] = Default::default();
        let mut named = false;
        for (pos, arg) in args.iter().enumerate() {
            let (slot, value) = match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if !named && pos < 7 => (pos, e),
                FunctionArg::ExprNamed {
                    name: Expr::Identifier(name),
                    arg: FunctionArgExpr::Expr(e),
                    operator: FunctionArgOperator::RightArrow | FunctionArgOperator::Assignment,
                }
                | FunctionArg::Named {
                    name,
                    arg: FunctionArgExpr::Expr(e),
                    operator: FunctionArgOperator::RightArrow | FunctionArgOperator::Assignment,
                } => {
                    named = true;
                    let key = crate::bind::ident_name(name);
                    let id = NAMES
                        .iter()
                        .position(|n| *n == key)
                        .ok_or_else(|| unsupported(format!("argument {key}")))?;
                    (id, e)
                }
                _ => return Err(unsupported("make_interval arguments")),
            };
            if fields[slot].is_some() {
                return Err(SqlError::Syntax(format!("duplicate parameter {}", NAMES[slot])));
            }
            let ty = if slot == 6 { LType::Double } else { LType::Int4 };
            fields[slot] = Some(input::implicit(self.bind_as(value, ty)?, ty, value)?);
        }
        let args = fields.into_iter().map(|v| v.unwrap_or(LExpr::Lit(Literal::Int(0)))).collect();
        Ok(LExpr::Call { function: Function::MakeInterval, args })
    }
}

pub(super) fn power(
    (left, lhs): (LExpr, &Expr),
    (right, rhs): (LExpr, &Expr),
) -> Result<LExpr, SqlError> {
    if !left.ty().is_float()
        && !right.ty().is_float()
        && [left.ty(), right.ty()].contains(&LType::Numeric)
    {
        return Err(unsupported("decimal exponentiation"));
    }
    let left = input::implicit(left, LType::Double, lhs)?;
    let right = input::implicit(right, LType::Double, rhs)?;
    if ![left.ty(), right.ty()].iter().all(|&ty| super::is_numeric(ty) || ty == LType::Unknown) {
        return Err(unsupported("non-numeric power"));
    }
    Ok(LExpr::Call { function: Function::Power, args: vec![left, right] })
}
