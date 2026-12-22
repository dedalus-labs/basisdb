//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Evaluate scalar functions against the current input row.
use super::RowError;
use crate::SqlError;
use crate::interval::{self, Interval};
use crate::logical::{Function, LExpr, LType};
use crate::temporal as t;
use basisdb_mvcc::Value;

fn fields(parts: &[Value]) -> Result<[i32; 3], RowError> {
    let [Value::Int(a), Value::Int(b), Value::Int(c)] = parts else {
        return Err(RowError::Corrupt("invalid calendar arguments".into()));
    };
    let int = |n: i64| i32::try_from(n).map_err(|_| RowError::Overflow("integer".into()));
    Ok([int(*a)?, int(*b)?, int(*c)?])
}

fn make_time(values: &[Value]) -> Result<i64, RowError> {
    let [Value::Int(hour), Value::Int(minute), seconds] = values else {
        return Err(RowError::Corrupt("invalid time arguments".into()));
    };
    let sec = match seconds {
        Value::Int(_) => super::arithmetic::float(seconds)?,
        Value::Str(s) => s.parse().map_err(|_| RowError::Overflow("second".into()))?,
        _ => return Err(RowError::Corrupt("invalid clock seconds".into())),
    };
    let int = |n: i64| i32::try_from(n).map_err(|_| RowError::Overflow("integer".into()));
    Ok(t::make_time(int(*hour)?, int(*minute)?, sec).map_err(SqlError::from)?)
}

fn make_timestamp(values: &[Value]) -> Result<i64, RowError> {
    let Some((date, time)) = values.split_at_checked(3) else {
        return Err(RowError::Corrupt("invalid timestamp arguments".into()));
    };
    let [year, month, day] = fields(date)?;
    let days = t::make_date(year, month, day).map_err(SqlError::from)?;
    Ok(t::combine_date_time(days, make_time(time)?).map_err(SqlError::from)?)
}

pub(super) fn eval(
    function: &Function,
    args: &[LExpr],
    values: &[Value],
) -> Result<Value, RowError> {
    match function {
        Function::Overlaps(ty) => return super::arithmetic::overlaps(*ty, args, values),
        Function::NullIf(ty) => {
            let [first, second] = values else {
                return Err(RowError::Corrupt("NULLIF arity".into()));
            };
            if first == &Value::Null || second == &Value::Null {
                return Ok(first.clone());
            }
            return Ok(if super::numeric::compare(first, *ty, second, args[1].ty())?.is_eq() {
                Value::Null
            } else {
                first.clone()
            });
        }
        Function::Format => return crate::routine::format(args, values),
        Function::Routine(program) => return program.invoke(values),
        _ => {}
    }
    if values.contains(&Value::Null) {
        return Ok(Value::Null);
    }
    let input = || args[0].ty();
    Ok(match (function, values) {
        (Function::IntegerBits { op, ty }, _) => integer_bits(*op, *ty, values)?,
        (Function::Gcd(ty) | Function::Lcm(ty), [Value::Int(a), Value::Int(b)]) => {
            multiple(*ty, *a, *b, matches!(function, Function::Lcm(_)))?
        }
        (Function::Modulo(_), [Value::Int(a), Value::Int(b)]) => {
            if *b == 0 {
                return Err(RowError::DivisionByZero);
            }
            // MIN / -1 overflows while its remainder is exactly zero.
            Value::Int(a.wrapping_rem(*b))
        }
        (Function::ToChar, [Value::Int(value), Value::Str(pattern)]) if input().is_integer() => {
            super::number_format::integer_format(*value, input(), pattern)?
        }
        (Function::FloatSend, [Value::Float(n)]) => {
            let bytes = if input() == LType::Real {
                crate::float::real(n.get())?.to_be_bytes().to_vec()
            } else {
                n.get().to_be_bytes().to_vec()
            };
            Value::Bytes(bytes)
        }
        (Function::Power, [base, exponent]) => super::arithmetic::power(base, exponent)?,
        (Function::Round(_), [Value::Float(n)]) => {
            Value::Float(crate::float::ordered(n.get().round_ties_even()))
        }
        (Function::Round(_), [Value::Str(s)])
            if matches!(s.as_str(), "Infinity" | "-Infinity" | "NaN") =>
        {
            values[0].clone()
        }
        (Function::Round(_), [n]) => Value::Str(
            super::numeric::decimal(n)?
                .with_scale_round(0, bigdecimal::RoundingMode::HalfUp)
                .to_plain_string(),
        ),
        (Function::MakeInterval, [_, _, _, _, _, _, secs]) => {
            let [years, months, weeks] = fields(&values[..3])?;
            let [days, hours, minutes] = fields(&values[3..6])?;
            Value::Bytes(
                interval::make_interval(
                    [years, months, weeks, days, hours, minutes],
                    super::arithmetic::float(secs)?,
                )?
                .encode(),
            )
        }
        (Function::Concat, [_, _]) => {
            let mut text = String::new();
            for value in values {
                match value {
                    Value::Int(x) => text.push_str(&x.to_string()),
                    Value::Bool(x) => text.push_str(&x.to_string()),
                    Value::Str(x) => text.push_str(x),
                    _ => return Err(RowError::Unsupported("concatenation of this type".into())),
                }
            }
            Value::Str(text)
        }
        (Function::Encode, [Value::Bytes(data), Value::Str(format)]) => {
            let encoding = match format.to_ascii_lowercase().as_str() {
                "hex" => &data_encoding::HEXLOWER,
                "base32hex" => &data_encoding::BASE32HEX,
                _ => return Err(RowError::Unsupported(format!("encoding {format}"))),
            };
            Value::Str(encoding.encode(data))
        }
        (Function::MakeDate, _) => {
            let [y, m, d] = fields(values)?;
            Value::Int(t::make_date(y, m, d).map_err(SqlError::from)?)
        }
        (Function::MakeTime, _) => Value::Int(make_time(values)?),
        (Function::MakeTimestamp, _) => Value::Int(make_timestamp(values)?),
        (Function::IsFinite, [Value::Int(n)]) => Value::Bool(if input() == LType::Date {
            t::finite_date(*n)
        } else {
            t::finite_timestamp(*n)
        }),
        (Function::DateTrunc(ty), [Value::Str(unit), value, rest @ ..]) => {
            truncate(unit, value, args[1].ty(), (*ty, rest))?
        }
        (Function::IsFinite, [Value::Bytes(raw)]) => {
            Value::Bool(Interval::decode(raw)?.is_finite())
        }
        (Function::ToChar, [Value::Bytes(data), Value::Str(pattern)])
            if input() == LType::Interval =>
        {
            let interval = Interval::decode(data)?;
            if !interval.is_finite() || pattern.is_empty() {
                return Ok(Value::Null);
            }
            Value::Str(t::to_char_interval(interval, pattern).map_err(SqlError::from)?)
        }
        (Function::ToChar, [Value::Int(us), Value::Str(pattern)])
            if matches!(input().base(), LType::Timestamp | LType::Timestamptz) =>
        {
            if !t::finite_timestamp(*us) || pattern.is_empty() {
                return Ok(Value::Null);
            }
            let session = crate::settings::current();
            let zone = (input().base() == LType::Timestamptz).then_some(session.zone.as_str());
            Value::Str(t::to_char(*us, zone, pattern).map_err(SqlError::from)?)
        }
        (Function::DateBin(_), [Value::Bytes(raw), Value::Int(source), Value::Int(origin)]) => {
            Value::Int(interval::date_bin(Interval::decode(raw)?, *source, *origin)?)
        }
        (Function::Age, [Value::Int(a), rest @ ..]) => age(*a, rest, input())?,
        (Function::IntervalHash, [Value::Bytes(raw)]) => {
            Value::Int(i64::from(Interval::decode(raw)?.postgres_hash()))
        }
        (Function::QualifyInterval { field, precision }, [Value::Bytes(raw)]) => {
            Value::Bytes(Interval::decode(raw)?.qualify(*field, *precision)?.encode())
        }
        (Function::JustifyHours, [Value::Bytes(v)]) => {
            Value::Bytes(Interval::decode(v)?.justify_hours()?.encode())
        }
        (Function::JustifyDays, [Value::Bytes(v)]) => {
            Value::Bytes(Interval::decode(v)?.justify_days()?.encode())
        }
        (Function::JustifyInterval, [Value::Bytes(v)]) => {
            Value::Bytes(Interval::decode(v)?.justify_interval()?.encode())
        }
        (Function::SessionZone, []) => Value::Str(crate::settings::current().zone),
        (
            Function::DateAdd { subtract },
            [Value::Int(timestamp), Value::Bytes(delta), rest @ ..],
        ) => {
            let session = crate::settings::current();
            let zone = zone(rest, &session.zone)?;
            let span = Interval::decode(delta)?;
            let span = if *subtract { span.neg()? } else { span };
            Value::Int(interval::add_to_timestamp(*timestamp, span, Some(zone))?)
        }
        (Function::Timezone(LType::Timetz(_)), [zone, clock]) => zoned_time(zone, clock)?,
        (Function::Timezone(ty), [Value::Bytes(raw), Value::Int(timestamp)]) => {
            let span = Interval::decode(raw)?;
            let zoned = *ty == LType::Timestamp;
            Value::Int(span.timezone(*timestamp, zoned, crate::settings::current().intervals)?)
        }
        (Function::Timezone(ty), [Value::Str(zone), Value::Int(x)]) => {
            let value = if *ty == LType::Timestamp {
                t::local_timestamp(*x, zone)
            } else {
                t::utc_timestamp(*x, zone)
            };
            Value::Int(value.map_err(SqlError::from)?)
        }
        (Function::MakeTimestamptz, [_, _, _, _, _, _, rest @ ..]) => {
            let session = crate::settings::current();
            let zone = zone(rest, &session.zone)?;
            let civil = make_timestamp(&values[..6])?;
            Value::Int(t::utc_timestamp(civil, zone).map_err(SqlError::from)?)
        }
        (Function::UuidV4, []) => Value::Str(uuid::Uuid::new_v4().to_string()),
        (Function::UuidV7, [Value::Bytes(data)]) => shifted_uuid(Interval::decode(data)?)?,
        (Function::UuidV7, []) => Value::Str(uuid::Uuid::now_v7().to_string()),
        (Function::UuidVersion | Function::UuidTimestamp, [Value::Str(text)]) => {
            uuid_field(function, text)?
        }
        _ => return Err(RowError::Corrupt(format!("invalid arguments for {function:?}"))),
    })
}

fn multiple(ty: LType, lhs: i64, rhs: i64, lcm: bool) -> Result<Value, RowError> {
    use num_integer::Integer;
    // Nonnegative wide intermediates can represent abs(MIN) and the
    // product of two signed 64-bit magnitudes without overflow.
    let a = i128::from(lhs).abs();
    let b = i128::from(rhs).abs();
    let n = if lcm { a.lcm(&b) } else { a.gcd(&b) };
    let result = i64::try_from(n).map_err(|_| SqlError::IntegerRange(ty))?;
    ty.check_integer(result)?;
    Ok(Value::Int(result))
}

fn integer_bits(op: crate::bits::BitOp, ty: LType, args: &[Value]) -> Result<Value, RowError> {
    use crate::bits::BitOp;
    use Value::Int;
    let result = match (op, args) {
        (BitOp::And, [Int(a), Int(b)]) => a & b,
        (BitOp::Or, [Int(a), Int(b)]) => a | b,
        (BitOp::Xor, [Int(a), Int(b)]) => a ^ b,
        (BitOp::Not, [Int(a)]) => !a,
        (BitOp::ShiftLeft | BitOp::ShiftRight, [Int(n), Int(k)]) => {
            let count =
                i32::try_from(*k).map_err(|_| SqlError::IntegerRange(LType::Int4))?.cast_unsigned();
            // PostgreSQL promotes smallint to int before the shift. Use
            // the width of the promoted operand to wrap the shift count.
            let (count, extension) = match ty {
                LType::Int2 => (count % 32, 48),
                LType::Int4 => (count % 32, 32),
                LType::Int => (count % 64, 0),
                _ => return Err(RowError::Corrupt("invalid integer width".into())),
            };
            let bits =
                if op == BitOp::ShiftLeft { n.wrapping_shl(count) } else { n.wrapping_shr(count) };
            (bits << extension) >> extension
        }
        _ => return Err(RowError::Corrupt("invalid integer operator".into())),
    };
    Ok(Int(result))
}

fn uuid_field(function: &Function, text: &str) -> Result<Value, RowError> {
    let id = uuid::Uuid::parse_str(text).map_err(|_| RowError::Corrupt("invalid UUID".into()))?;
    if id.get_variant() != uuid::Variant::RFC4122 {
        return Ok(Value::Null);
    }
    let bytes = id.as_bytes();
    if *function == Function::UuidVersion {
        return Ok(Value::Int(i64::from(bytes[6] >> 4)));
    }
    let instant = match bytes[6] >> 4 {
        1 => {
            let (low, mid, high, _) = id.as_fields();
            let ticks = (i64::from(high & 4095) << 48) | (i64::from(mid) << 32) | i64::from(low);
            ticks / 10 - 12_219_292_800_000_000
        }
        7 => bytes[..6].iter().fold(0i64, |n, b| (n << 8) | i64::from(*b)) * 1000,
        _ => return Ok(Value::Null),
    };
    Ok(Value::Int(instant))
}

fn zone<'a>(args: &'a [Value], session: &'a str) -> Result<&'a str, RowError> {
    match args {
        [] => Ok(session),
        [Value::Str(s)] => Ok(s),
        _ => Err(RowError::Unsupported("non-text time zone".into())),
    }
}

fn truncate(
    unit: &str,
    value: &Value,
    ty: LType,
    (output, rest): (LType, &[Value]),
) -> Result<Value, RowError> {
    let session = crate::settings::current();
    let zone = zone(rest, &session.zone)?;
    let v = match value {
        Value::Bytes(b) => return Ok(Value::Bytes(Interval::decode(b)?.truncate(unit)?.encode())),
        Value::Int(days) if ty == LType::Date => t::date_trunc_date(unit, *days, zone),
        Value::Int(n) => t::date_trunc(unit, *n, (output == LType::Timestamptz).then_some(zone)),
        _ => return Err(RowError::Corrupt("invalid date_trunc operand".into())),
    };
    Ok(Value::Int(v.map_err(SqlError::from)?))
}

fn age(first: i64, rest: &[Value], ty: LType) -> Result<Value, RowError> {
    let session = crate::settings::current();
    let zone = (ty == LType::Timestamptz).then_some(session.zone.as_str());
    let (a, b) = match rest {
        [Value::Int(other)] => (first, *other),
        [] => {
            let day = session.today().map_err(SqlError::from)?;
            let local = t::date_to_timestamp(day).map_err(SqlError::from)?;
            let midnight = if let Some(zone) = zone {
                t::utc_timestamp(local, zone).map_err(SqlError::from)?
            } else {
                local
            };
            (midnight, first)
        }
        _ => return Err(RowError::Unsupported("invalid age operands".into())),
    };
    Ok(Value::Bytes(interval::age(a, b, zone)?.encode()))
}

/// Only the leading 48 bits carry Unix milliseconds. Retain the generator's
/// monotonic submillisecond counter, version, variant and random tail.
fn shifted_uuid(delta: Interval) -> Result<Value, RowError> {
    if !delta.is_finite() {
        return Err(SqlError::InfiniteUuidShift.into());
    }
    let mut bytes = uuid::Uuid::now_v7().into_bytes();
    let start = bytes[..6].iter().fold(0i64, |n, b| (n << 8) | i64::from(*b)) * 1000;
    let end = interval::add_to_timestamp(start, delta, Some(&crate::settings::current().zone))
        .map_err(|_| SqlError::UuidTimestamp)?;
    let ms = end.div_euclid(1000);
    if !(0..(1_i64 << 48)).contains(&ms) {
        return Err(SqlError::UuidTimestamp.into());
    }
    bytes[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    Ok(Value::Str(uuid::Uuid::from_bytes(bytes).to_string()))
}

fn zoned_time(zone: &Value, source: &Value) -> Result<Value, RowError> {
    let now = crate::bind::START.get();
    let session = crate::settings::current();
    let time = match source {
        Value::Bytes(raw) => t::ZonedTime::decode(raw),
        Value::Int(clock) => t::ZonedTime::in_session(*clock, &session.zone, now),
        _ => return Err(RowError::Corrupt("expected a clock".into())),
    }
    .map_err(SqlError::from)?;
    let projected = match zone {
        Value::Bytes(raw) => {
            time.at_offset(Interval::decode(raw)?.zone_seconds(session.intervals)?)
        }
        Value::Str(name) => time.at_zone(name, now),
        _ => return Err(RowError::Corrupt("expected a time zone".into())),
    }
    .map_err(SqlError::from)?;
    Ok(Value::Bytes(projected.encode()))
}
