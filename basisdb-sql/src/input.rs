//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Input routines shared by constants, assignments and validation.
use basisdb_mvcc::{OrderedF64, Value};
use sqlparser::ast::{DataType, TimezoneInfo};

use crate::error::{SqlError, unsupported};
use crate::logical::{LExpr, LType, Literal};
use crate::rows::{self, RowError};
use crate::{bits, temporal};

pub(crate) fn data_type(data: &DataType) -> Result<LType, SqlError> {
    if let Some(ty) = bits::data_type(data) {
        return Ok(ty?);
    }
    Ok(match data {
        DataType::Boolean | DataType::Bool => LType::Bool,
        DataType::Uuid => LType::Uuid,
        DataType::Custom(name, mods)
            if mods.is_empty() && crate::catalog::pg::name(name).as_deref() == Some("oid") =>
        {
            LType::Oid
        }
        DataType::Interval { fields: None, precision: None } => LType::Interval,
        DataType::Date => LType::Date,
        DataType::Bytea => LType::Bytea,
        DataType::Timestamp(p, zone) => {
            let zoned = matches!(zone, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz);
            match p {
                None | Some(6) => {
                    if zoned {
                        LType::Timestamptz
                    } else {
                        LType::Timestamp
                    }
                }
                Some(digits @ 0..=5) => LType::TimestampPrecision {
                    digits: u8::try_from(*digits)
                        .map_err(|_| unsupported("timestamp precision"))?,
                    zoned,
                },
                _ => return Err(unsupported("timestamp precision above 6")),
            }
        }
        DataType::Time(p, zone) => {
            let p = p.unwrap_or(6);
            let digits = u8::try_from(p)
                .ok()
                .filter(|&p| p <= 6)
                .ok_or_else(|| unsupported("time precision above 6"))?;
            if matches!(zone, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) {
                LType::Timetz(digits)
            } else {
                LType::Time(digits)
            }
        }
        DataType::Text => LType::Text,
        DataType::Real
        | DataType::Float4
        | DataType::Float(sqlparser::ast::ExactNumberInfo::Precision(1..=24)) => LType::Real,
        DataType::Float(
            sqlparser::ast::ExactNumberInfo::None
            | sqlparser::ast::ExactNumberInfo::Precision(25..=53),
        )
        | DataType::DoublePrecision
        | DataType::Float8 => LType::Double,
        DataType::Numeric(sqlparser::ast::ExactNumberInfo::None)
        | DataType::Decimal(sqlparser::ast::ExactNumberInfo::None) => LType::Numeric,
        DataType::Int(None) | DataType::Int4(None) | DataType::Integer(None) => LType::Int4,
        DataType::BigInt(None) | DataType::Int8(None) => LType::Int,
        DataType::SmallInt(None) | DataType::Int2(None) => LType::Int2,
        _ => return Err(unsupported(format!("the type {data}"))),
    })
}

/// The text validation API can also describe a constrained or composite
/// input without exposing it as a storable column type.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum InputType {
    Scalar(LType),
    Varchar(u32),
    Int2Vector,
}

impl std::fmt::Display for InputType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Scalar(ty) => ty.fmt(f),
            Self::Varchar(n) => write!(f, "varchar({n})"),
            Self::Int2Vector => f.write_str("int2vector"),
        }
    }
}
impl InputType {
    pub(crate) fn validate(self, text: &str) -> Result<(), SqlError> {
        match self {
            Self::Scalar(ty) => parse(text, ty).map(|_| ()),
            Self::Varchar(max) => varchar_end(text, max).map(|_| ()),
            Self::Int2Vector => text
                .split_ascii_whitespace()
                .try_for_each(|item| crate::catalog::integer_text(item, LType::Int2).map(|_| ())),
        }
    }
}

/// The limit counts characters. Only trailing spaces may be discarded.
pub(crate) fn varchar_end(text: &str, max: u32) -> Result<usize, SqlError> {
    let Some((end, _)) = text.char_indices().nth(max as usize) else { return Ok(text.len()) };
    if text[end..].bytes().any(|b| b != b' ') {
        return Err(SqlError::VarcharLength(max));
    }
    Ok(end)
}

pub(crate) fn named(name: &str) -> Result<InputType, SqlError> {
    use sqlparser::{dialect::PostgreSqlDialect, parser::Parser, tokenizer::Token};
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(name)
        .map_err(|e| SqlError::Syntax(e.to_string()))?;
    let data = parser.parse_data_type().map_err(|e| SqlError::Syntax(e.to_string()))?;
    if parser.next_token().token != Token::EOF {
        return Err(SqlError::Syntax(format!("invalid type name {name}")));
    }
    match &data {
        DataType::Varchar(Some(sqlparser::ast::CharacterLength::IntegerLength {
            length,
            unit: None,
        })) if (1..=10_485_760).contains(length) => Ok(InputType::Varchar(
            u32::try_from(*length).map_err(|_| unsupported("varchar length"))?,
        )),
        DataType::Varchar(None) => Ok(InputType::Scalar(LType::Text)),
        DataType::Custom(name, args)
            if args.is_empty() && crate::bind::object_name(name).as_deref() == Ok("int2vector") =>
        {
            Ok(InputType::Int2Vector)
        }
        _ => data_type(&data).map(InputType::Scalar),
    }
}

/// PostgreSQL permits unambiguous prefixes. "o" could mean "on" or "off".
fn boolean(text: &str) -> Option<bool> {
    let word = text.trim_ascii().to_ascii_lowercase();
    match word.as_str() {
        "" | "o" => None,
        s if ["true", "yes", "on", "1"].iter().any(|v| v.starts_with(s)) => Some(true),
        s if ["false", "no", "off", "0"].iter().any(|v| v.starts_with(s)) => Some(false),
        _ => None,
    }
}

/// Dashes are optional after groups of four digits. Canonical text keys
/// sort in the same order as the UUID bytes.
fn uuid(text: &str) -> Option<String> {
    let raw =
        if let Some(inner) = text.strip_prefix('{') { inner.strip_suffix('}')? } else { text };
    if !(32..=39).contains(&raw.len()) {
        return None;
    }
    let mut digits = String::with_capacity(32);
    for group in raw.split('-') {
        if group.is_empty() || group.len() % 4 != 0 || !group.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        digits.push_str(group);
    }
    uuid::Uuid::parse_str(&digits).ok().map(|u| u.to_string())
}

// Extended-query parameters can be decoded outside a bound statement.
// Within a statement, every relative temporal literal shares the same instant.
fn input_time() -> i64 {
    crate::bind::START.try_with(|t| *t).unwrap_or_else(|_| chrono::Utc::now().timestamp_micros())
}

pub(crate) fn parse(text: &str, ty: LType) -> Result<Literal, SqlError> {
    let invalid = || SqlError::Input { ty, text: text.to_owned() };
    Ok(match ty {
        LType::Timestamp | LType::Timestamptz | LType::TimestampPrecision { .. } => {
            let session = crate::settings::current();
            let now = input_time();
            let zone = (ty.base() == LType::Timestamptz).then_some(session.zone.as_str());
            Literal::Timestamp(temporal::parse_timestamp_with(
                text,
                ty.precision(),
                now,
                session.order,
                zone,
            )?)
        }
        LType::Interval => Literal::Bytes(
            crate::interval::Interval::parse(text, crate::settings::current().intervals)?.encode(),
        ),
        LType::Bytea => Literal::Bytes(
            hex::decode(text.strip_prefix("\\x").ok_or_else(invalid)?).map_err(|_| invalid())?,
        ),
        LType::Bool => Literal::Bool(boolean(text).ok_or_else(invalid)?),
        LType::Real | LType::Double => Literal::Float(crate::float::parse(text, ty)?),
        LType::Numeric => {
            let n = text.trim().parse::<bigdecimal::BigDecimal>().map_err(|_| invalid())?;
            let (_, scale) = n.as_bigint_and_exponent();
            // Bound the expansion of a short exponent before formatting.
            if !(-131_071..=16_383).contains(&scale)
                || i128::from(n.digits()) - i128::from(scale) > 131_072
            {
                return Err(SqlError::IntegerRange(ty));
            }
            Literal::Decimal(n.to_plain_string())
        }
        LType::Oid => Literal::Int(i64::from(crate::catalog::pg::oid::parse(text)?)),
        LType::Uuid => Literal::Text(uuid(text).ok_or_else(invalid)?),
        LType::Timetz(p) => {
            let zone = crate::settings::current().zone;
            let now = input_time();
            Literal::Bytes(temporal::ZonedTime::parse(text, p, &zone, now)?.encode())
        }
        LType::Time(p) => Literal::Int(temporal::parse_time(text, p)?),
        LType::Date => {
            let session = crate::settings::current();
            Literal::Int(temporal::parse_date_with(text, session.order, session.today()?)?)
        }
        LType::Bit(_) | LType::VarBit(_) => Literal::Text(bits::input(text, ty)?),
        LType::Text => Literal::Text(text.to_owned()),
        t if t.is_integer() => Literal::Int(crate::catalog::integer_text(text, t)?),
        _ => return Err(unsupported(format!("input for {ty}"))),
    })
}

pub(crate) fn constant(text: &str, ty: LType) -> Result<LExpr, SqlError> {
    Ok(LExpr::Typed { value: parse(text, ty)?, ty: ty.base() })
}

pub(crate) fn convert(value: Value, from: LType, to: LType) -> Result<Value, RowError> {
    if value == Value::Null || from == to {
        return Ok(value);
    }
    // An integral NUMERIC accumulator may use the compact i64 encoding.
    let from =
        if from == LType::Numeric && matches!(value, Value::Int(_)) { LType::Int } else { from };
    Ok(match (value, from, to) {
        (Value::List(values), LType::Array(element), LType::Text) => {
            let mut fields = Vec::with_capacity(values.len());
            for v in values {
                let token = match v {
                    Value::Null => "NULL".into(),
                    Value::Str(s)
                        if s.is_empty()
                            || s.eq_ignore_ascii_case("NULL")
                            || s.contains([',', '{', '}', '"', '\\'])
                            || s.chars().any(char::is_whitespace) =>
                    {
                        let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
                        format!("\"{escaped}\"")
                    }
                    Value::Str(s) => s,
                    Value::Int(n) => n.to_string(),
                    Value::Bool(b) => {
                        if b {
                            "t".into()
                        } else {
                            "f".into()
                        }
                    }
                    _ => {
                        return Err(RowError::Corrupt(format!(
                            "invalid {} array",
                            element.scalar()
                        )));
                    }
                };
                fields.push(token);
            }
            Value::Str(format!("{{{}}}", fields.join(",")))
        }
        (Value::Str(s), LType::Numeric, target) if target.is_integer() => {
            use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
            let n = s
                .parse::<BigDecimal>()
                .map_err(|_| SqlError::IntegerRange(target))?
                .with_scale_round(0, RoundingMode::HalfUp)
                .to_i64()
                .ok_or(SqlError::IntegerRange(target))?;
            target.check_integer(n)?;
            Value::Int(n)
        }
        (Value::Float(f), LType::Real | LType::Double, target) if target.is_integer() => {
            use bigdecimal::ToPrimitive;
            let n = f.get().round_ties_even().to_i64().ok_or(SqlError::IntegerRange(target))?;
            target.check_integer(n)?;
            Value::Int(n)
        }
        (Value::Bytes(b), LType::Interval, LType::Time(precision)) => {
            let time = crate::interval::Interval::decode(&b)?.to_time()?;
            Value::Int(temporal::round_time(time, precision).map_err(SqlError::from)?)
        }
        (Value::Int(n), t, LType::Numeric) if t.is_integer() => Value::Str(n.to_string()),
        (Value::Int(n), t, target) if t.is_integer() && target.is_float() => {
            Value::Float(crate::float::integer(n, target))
        }
        (Value::Str(s), LType::Numeric, target) if target.is_float() => {
            rows::to_value(&parse(&s, to)?)
        }
        (Value::Float(n), src, LType::Text) => Value::Str(crate::float::text(n.get(), src)?),
        (Value::Float(n), src, LType::Numeric) => Value::Str(crate::float::decimal(n.get(), src)?),
        (Value::Float(n), LType::Double, LType::Real) => {
            Value::Float(crate::float::ordered(f64::from(crate::float::real(n.get())?)))
        }
        (Value::Float(n), LType::Real, LType::Double) => Value::Float(n),
        (Value::Int(n), source, LType::Oid) if source.is_integer() => {
            Value::Int(i64::from(crate::catalog::pg::oid::cast(n, source)?))
        }
        (Value::Int(n), LType::Oid, LType::Int4) => {
            let oid = u32::try_from(n).map_err(|_| SqlError::OidRange)?;
            Value::Int(i64::from(oid.cast_signed()))
        }
        (Value::Int(n), LType::Oid, LType::Int) => Value::Int(n),
        (Value::Str(text), LType::Uuid, LType::Bytea) => {
            let id = uuid::Uuid::parse_str(&text)
                .map_err(|_| RowError::Corrupt("invalid uuid".into()))?;
            Value::Bytes(id.as_bytes().to_vec())
        }
        (Value::Bytes(bytes), LType::Bytea, LType::Uuid) => {
            let id =
                uuid::Uuid::from_slice(&bytes).map_err(|_| SqlError::UuidLength(bytes.len()))?;
            Value::Str(id.to_string())
        }
        (Value::Bool(v), _, LType::Text) => Value::Str(v.to_string()),
        (v, src @ (LType::Timetz(_) | LType::Time(_)), dst) => clock_cast(v, src, dst)?,
        (Value::Int(n), LType::Date, LType::Text) => {
            let session = crate::settings::current();
            Value::Str(temporal::format_date_with(n, session.style, session.order))
        }
        (Value::Int(n), src, dst) if src.is_calendar() => {
            timestamp_cast(n, src.base(), dst).map_err(SqlError::from)?
        }
        (Value::Int(n), LType::Int4, LType::Bool) => Value::Bool(n != 0),
        (Value::Bool(b), LType::Bool, LType::Int4) => Value::Int(i64::from(b)),
        (Value::Int(n), t, LType::Text) if t.is_integer() || t == LType::Oid => {
            Value::Str(n.to_string())
        }
        (Value::Int(n), t, u) if t.is_integer() && u.is_integer() => {
            to.check_integer(n)?;
            Value::Int(n)
        }
        (Value::Str(s), LType::Text, t) => rows::to_value(&parse(&s, t)?),
        (Value::Str(s), LType::Uuid, LType::Text) => Value::Str(s),
        _ => return Err(RowError::Unsupported(format!("casting {from} to {to}"))),
    })
}

use temporal::{
    date_part_date, date_part_time, date_part_timestamp, extract_date, extract_time,
    extract_timestamp,
};

pub(crate) fn date_part(
    value: Value,
    from: LType,
    unit: &str,
    ty: LType,
) -> Result<Value, RowError> {
    if let (Value::Bytes(bytes), LType::Timetz(_)) = (&value, from) {
        let time = temporal::ZonedTime::decode(bytes).map_err(SqlError::from)?;
        return Ok(match ty {
            LType::Double => {
                Value::Float(OrderedF64::new(time.date_part(unit).map_err(SqlError::from)?))
            }
            _ => Value::Str(time.extract(unit).map_err(SqlError::from)?),
        });
    }
    if let (Value::Bytes(bytes), LType::Interval) = (&value, from) {
        let interval = crate::interval::Interval::decode(bytes)?;
        return Ok(match ty {
            LType::Double => {
                interval.date_part(unit)?.map_or(Value::Null, |v| Value::Float(OrderedF64::new(v)))
            }
            _ => interval.extract(unit)?.map_or(Value::Null, Value::Str),
        });
    }
    let Value::Int(n) = value else {
        return if value == Value::Null {
            Ok(value)
        } else {
            Err(RowError::Corrupt("invalid temporal value".into()))
        };
    };
    let session = crate::settings::current();
    let zone = (from.base() == LType::Timestamptz).then_some(session.zone.as_str());
    let decimal = |v: Option<String>| v.map_or(Value::Null, Value::Str);
    let float = |v: Option<f64>| v.map_or(Value::Null, |n| Value::Float(OrderedF64::new(n)));

    match (from.base(), ty) {
        (LType::Time(_), LType::Numeric) => extract_time(unit, n).map(Value::Str),
        (LType::Time(_), LType::Double) => date_part_time(unit, n).map(|v| float(Some(v))),
        (LType::Date, LType::Numeric) => extract_date(unit, n).map(decimal),
        (LType::Date, LType::Double) => date_part_date(unit, n).map(float),
        (LType::Timestamp | LType::Timestamptz, LType::Numeric) => {
            extract_timestamp(unit, n, zone).map(decimal)
        }
        (LType::Timestamp | LType::Timestamptz, LType::Double) => {
            date_part_timestamp(unit, n, zone).map(float)
        }
        _ => return Err(RowError::Unsupported(format!("date field {unit} of {from}"))),
    }
    .map_err(SqlError::from)
    .map_err(RowError::Input)
}

pub(crate) fn string(expr: &sqlparser::ast::Expr) -> Result<&str, SqlError> {
    // PostgreSQL deparses a constant text argument with an explicit cast.
    let expr = match expr {
        sqlparser::ast::Expr::Cast { expr, data_type: DataType::Text, format: None, .. } => {
            expr.as_ref()
        }
        expr => expr,
    };
    if let sqlparser::ast::Expr::Value(v) = expr
        && let sqlparser::ast::Value::SingleQuotedString(s) = &v.value
    {
        return Ok(s);
    }
    Err(unsupported("a nonconstant type or field name"))
}

fn timestamp_cast(
    value: i64,
    source: LType,
    target: LType,
) -> Result<Value, temporal::TemporalError> {
    use LType::{Date, Time, Timestamp, Timestamptz, Timetz};
    let session = crate::settings::current();
    let mut timestamp = if source == Date {
        temporal::date_to_timestamp(value)
            .map_err(|_| temporal::TemporalError::DateTimestampRange)?
    } else {
        value
    };
    if matches!(target, Timetz(_)) {
        if !temporal::finite_timestamp(timestamp) {
            return Ok(Value::Null);
        }
        let clock = temporal::ZonedTime::from_timestamp(timestamp, &session.zone)?;
        return Ok(Value::Bytes(clock.round(target.precision())?.encode()));
    }
    if source == Timestamptz && target.base() != Timestamptz {
        timestamp = temporal::local_timestamp(timestamp, &session.zone)?;
    } else if source != Timestamptz
        && target.base() == Timestamptz
        && temporal::finite_timestamp(timestamp)
    {
        let utc = temporal::epoch::local_key(temporal::timestamp_key(timestamp), &session.zone)?;
        timestamp = temporal::epoch::encode(utc).map_err(|error| {
            if source == Date { temporal::TemporalError::DateTimestampRange } else { error }
        })?;
    }
    Ok(match target.base() {
        Date => Value::Int(match timestamp {
            i64::MIN => i64::from(i32::MIN),
            i64::MAX => i64::from(i32::MAX),
            _ => temporal::epoch::split(timestamp).0,
        }),
        Time(_) if !temporal::finite_timestamp(timestamp) => Value::Null,
        Time(p) => Value::Int(temporal::round_time(temporal::epoch::split(timestamp).1, p)?),
        Timestamp | Timestamptz => {
            Value::Int(temporal::round_timestamp(timestamp, target.precision())?)
        }
        _ => return Err(temporal::TemporalError::TimestampOverflow),
    })
}

fn clock_cast(value: Value, from: LType, to: LType) -> Result<Value, RowError> {
    Ok(match (value, from, to) {
        (Value::Int(n), LType::Time(_), LType::Interval) => {
            Value::Bytes(crate::interval::Interval { micros: n, ..Default::default() }.encode())
        }
        (Value::Bytes(b), LType::Timetz(_), target) => {
            let time = temporal::ZonedTime::decode(&b).map_err(SqlError::from)?;
            match target {
                LType::Text => Value::Str(time.to_string()),
                LType::Time(p) => Value::Int(time.round(p).map_err(SqlError::from)?.clock()),
                LType::Timetz(p) => Value::Bytes(time.round(p).map_err(SqlError::from)?.encode()),
                _ => return Err(RowError::Unsupported(format!("casting {from} to {to}"))),
            }
        }
        (Value::Int(n), LType::Time(_), LType::Timetz(p)) => {
            let zone = crate::settings::current().zone;
            let time = temporal::ZonedTime::in_session(n, &zone, crate::bind::START.get())
                .and_then(|t| t.round(p))
                .map_err(SqlError::from)?;
            Value::Bytes(time.encode())
        }
        (Value::Int(n), LType::Time(_), LType::Text) => Value::Str(temporal::format_time(n)),
        (Value::Int(n), LType::Time(_), LType::Time(p)) => {
            Value::Int(temporal::round_time(n, p).map_err(SqlError::from)?)
        }
        _ => return Err(RowError::Unsupported(format!("casting {from} to {to}"))),
    })
}
