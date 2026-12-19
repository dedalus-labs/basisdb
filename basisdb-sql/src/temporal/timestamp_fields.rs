//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Calendar and elapsed-time projections for SQL timestamp expressions.

use bigdecimal::{BigDecimal, num_bigint::BigInt};
use chrono::Datelike;

use super::date;
use super::epoch::{self, timestamp_key};
use super::timestamp::{DAY, SECOND, finite_timestamp, local_timestamp, midnight, utc_timestamp};
use super::{TemporalError, extract_time, unit::Unit, zone};

fn ty(timezone: Option<&str>) -> &'static str {
    if timezone.is_some() { "timestamp with time zone" } else { "timestamp without time zone" }
}

// Preserve the distinction between exact EXTRACT and float8 date_part
// until the result crosses the expression boundary.
enum Field {
    Integer(i64),
    Clock(i64),
    Julian { day: i64, micros: i64 },
    Epoch(i128),
    Infinity,
    NegativeInfinity,
}

fn part(unit: &str, micros: i64, timezone: Option<&str>) -> Result<Option<Field>, TemporalError> {
    let ty = ty(timezone);
    let field = Unit::parse(unit, ty)?;
    let unsupported = || TemporalError::Unsupported { ty, unit: unit.to_ascii_lowercase() };
    if !finite_timestamp(micros) {
        return match field {
            Unit::Year
            | Unit::Decade
            | Unit::Century
            | Unit::Millennium
            | Unit::Julian
            | Unit::IsoYear
            | Unit::Epoch => {
                Ok(Some(if micros < 0 { Field::NegativeInfinity } else { Field::Infinity }))
            }
            _ => Ok(None),
        };
    }
    let seconds = match timezone {
        Some(name) => zone::observed(name, micros)?.0,
        None => 0,
    };
    let local = epoch::wall(timestamp_key(micros) + i128::from(seconds) * i128::from(SECOND))?;
    let (days, clock) = epoch::split(local);
    Ok(Some(match field {
        Unit::Microsecond | Unit::Millisecond | Unit::Second | Unit::Minute | Unit::Hour => {
            Field::Clock(clock)
        }
        Unit::TimeZone | Unit::TimeZoneHour | Unit::TimeZoneMinute if timezone.is_none() => {
            return Err(unsupported());
        }
        Unit::TimeZone => Field::Integer(i64::from(seconds)),
        Unit::TimeZoneHour => Field::Integer(i64::from(seconds / 3600)),
        Unit::TimeZoneMinute => Field::Integer(i64::from(seconds / 60 % 60)),
        Unit::Epoch => Field::Epoch(timestamp_key(micros)),
        Unit::Julian => Field::Julian { day: days + date::JULIAN_EPOCH, micros: clock },
        _ => Field::Integer(date::integer_field(field, days).ok_or_else(unsupported)?),
    }))
}

/// Extract a NUMERIC field, or SQL NULL for the cyclic fields of infinities.
pub fn extract_timestamp(
    unit: &str,
    micros: i64,
    timezone: Option<&str>,
) -> Result<Option<String>, TemporalError> {
    let Some(field) = part(unit, micros, timezone)? else { return Ok(None) };
    Ok(Some(match field {
        Field::Integer(n) => n.to_string(),
        Field::Clock(clock) => extract_time(unit, clock)?,
        Field::Epoch(value) => BigDecimal::new(value.into(), 6).to_plain_string(),
        Field::Julian { day, micros } => julian(day, micros),
        Field::Infinity => "Infinity".into(),
        Field::NegativeInfinity => "-Infinity".into(),
    }))
}

/// Return a double precision timestamp field, as used by `date_part`.
#[expect(clippy::cast_precision_loss, reason = "date_part defines a binary64 result")]
pub fn date_part_timestamp(
    unit: &str,
    micros: i64,
    timezone: Option<&str>,
) -> Result<Option<f64>, TemporalError> {
    let Some(field) = part(unit, micros, timezone)? else { return Ok(None) };
    Ok(Some(match field {
        Field::Integer(n) => n as f64,
        Field::Clock(clock) => super::date_part_time(unit, clock)?,
        Field::Epoch(value) => value as f64 / 1_000_000.0,
        Field::Julian { day, micros } => day as f64 + micros as f64 / 86_400_000_000.0,
        Field::Infinity => f64::INFINITY,
        Field::NegativeInfinity => f64::NEG_INFINITY,
    }))
}

/// `date_part(text, date)` first promotes the date to a plain timestamp.
pub fn date_part_date(unit: &str, days: i64) -> Result<Option<f64>, TemporalError> {
    date_part_timestamp(unit, date_to_timestamp(days)?, None)
}

/// Match the NUMERIC division display scale for the fractional Julian day.
fn julian(days: i64, clock: i64) -> String {
    let mut leading = clock;
    let mut weight = 0;
    while leading >= 10_000 {
        leading /= 10_000;
        weight += 1;
    }
    let scale = 16 + 4 * (2 + u32::from(leading <= DAY / 100_000_000) - weight);
    let factor = BigInt::from(10).pow(scale);
    let rounded = (BigInt::from(clock) * &factor + DAY / 2) / DAY;
    let whole = BigInt::from(days) * factor;
    BigDecimal::new(whole + rounded, i64::from(scale)).to_plain_string()
}

/// Return a date's local midnight in Unix microseconds, preserving infinities.
pub fn date_to_timestamp(days: i64) -> Result<i64, TemporalError> {
    if !date::finite_date(days) {
        return Ok(if days < 0 { i64::MIN } else { i64::MAX });
    }
    midnight(days)
}

/// Combine a date with a signed wall clock, preserving infinite dates.
/// A displacement may put the result on the previous or following day.
pub fn combine_date_time(days: i64, clock: i64) -> Result<i64, TemporalError> {
    if !date::finite_date(days) {
        return date_to_timestamp(days);
    }
    let midnight = (i128::from(days) + i128::from(date::UNIX_DAYS)) * i128::from(DAY);
    super::epoch::encode(midnight + i128::from(clock))
}

/// Truncate fields using the session's wall clock. Only truncation to a day
/// or larger must resolve a new zone offset across an intervening transition.
pub fn date_trunc(unit: &str, micros: i64, timezone: Option<&str>) -> Result<i64, TemporalError> {
    let ty = ty(timezone);
    let field = Unit::parse(unit, ty)?;
    let unsupported = || TemporalError::Unsupported { ty, unit: unit.to_ascii_lowercase() };
    if matches!(field, Unit::TimeZone | Unit::TimeZoneHour | Unit::TimeZoneMinute) {
        return Err(unsupported());
    }
    if matches!(
        field,
        Unit::Epoch
            | Unit::DayOfWeek
            | Unit::IsoDayOfWeek
            | Unit::DayOfYear
            | Unit::IsoYear
            | Unit::Julian
    ) {
        return Err(TemporalError::Unknown { ty, unit: unit.to_ascii_lowercase() });
    }
    if !finite_timestamp(micros) {
        return Ok(micros);
    }
    let local = match timezone {
        Some(zone) => local_timestamp(micros, zone)?,
        None => micros,
    };
    let step = match field {
        Unit::Microsecond => Some(1),
        Unit::Millisecond => Some(1000),
        Unit::Second => Some(SECOND),
        Unit::Minute => Some(60 * SECOND),
        Unit::Hour => Some(3600 * SECOND),
        _ => None,
    };
    if let Some(step) = step {
        return epoch::encode(
            timestamp_key(micros) - timestamp_key(local).rem_euclid(i128::from(step)),
        );
    }
    let (date, _) = epoch::split(local);
    let (within, offset) = date::fields(date);
    let y = i32::try_from(offset + i64::from(within.year()))
        .map_err(|_| TemporalError::TimestampOverflow)?;
    let m = within.month();
    let day = match field {
        Unit::Day => Some(date),
        Unit::Week => Some(date - i64::from(within.weekday().num_days_from_monday())),
        Unit::Month => date::civil_days(y, m, 1),
        Unit::Quarter => date::civil_days(y, 1 + (m - 1) / 3 * 3, 1),
        Unit::Year => date::civil_days(y, 1, 1),
        Unit::Decade => date::civil_days(y.div_euclid(10) * 10, 1, 1),
        Unit::Century => date::civil_days((y - 1).div_euclid(100) * 100 + 1, 1, 1),
        Unit::Millennium => date::civil_days((y - 1).div_euclid(1000) * 1000 + 1, 1, 1),
        _ => return Err(unsupported()),
    }
    .ok_or(TemporalError::TimestampOverflow)?;
    let midnight = midnight(day)?;
    match timezone {
        Some(zone) => utc_timestamp(midnight, zone),
        None => Ok(midnight),
    }
}

/// `date_trunc(text, date)` resolves local midnight in the session time zone
/// and returns an instant, as in the timestamptz overload.
pub fn date_trunc_date(unit: &str, days: i64, zone: &str) -> Result<i64, TemporalError> {
    let instant = utc_timestamp(date_to_timestamp(days)?, zone)?;
    date_trunc(unit, instant, Some(zone))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::{
        DateOrder, DateStyle, format_timestamp_with, parse_date, parse_timestamp,
    };

    #[test]
    fn truncating_calendar_eras_recomputes_the_offset() -> Result<(), TemporalError> {
        let zone = "America/Los_Angeles";
        for (unit, input, expected) in [
            ("millennium", "1970-03-20", "Thu Jan 01 00:00:00 1001 LMT"),
            ("century", "1970-03-20", "Tue Jan 01 00:00:00 1901 PST"),
            ("century", "2004-08-10", "Mon Jan 01 00:00:00 2001 PST"),
            ("century", "0002-02-04", "Mon Jan 01 00:00:00 0001 LMT"),
            ("century", "0055-08-10 BC", "Tue Jan 01 00:00:00 0100 LMT BC"),
            ("decade", "1993-12-25", "Mon Jan 01 00:00:00 1990 PST"),
            ("decade", "0004-12-25", "Sat Jan 01 00:00:00 0001 LMT BC"),
            ("decade", "0002-12-31 BC", "Mon Jan 01 00:00:00 0011 LMT BC"),
        ] {
            let value = date_trunc_date(unit, parse_date(input)?, zone)?;
            let formatted =
                format_timestamp_with(value, DateStyle::Postgres, DateOrder::Mdy, Some(zone))?;
            assert_eq!(formatted, expected);
        }
        Ok(())
    }

    #[test]
    fn julian_day_keeps_fractional_time() -> Result<(), TemporalError> {
        let micros = parse_timestamp("2001-01-01 23:59:59.123456", 6, 0)?;
        assert_eq!(
            extract_timestamp("julian", micros, None)?.as_deref(),
            Some("2451911.99998985481481481481")
        );
        assert_eq!(extract_timestamp("isoyear", micros, None)?.as_deref(), Some("2001"));
        Ok(())
    }
}
