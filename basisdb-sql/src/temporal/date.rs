//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A Postgres DATE is a day count from 2000-01-01. The two extreme signed
//! 32-bit values represent infinities and remain ordered outside finite dates.

use chrono::{DateTime, Datelike, NaiveDate, TimeDelta, Utc};

use super::{TemporalError, unit::Unit};

pub(crate) const UNIX_DAYS: i64 = 10_957;
pub(crate) const JULIAN_EPOCH: i64 = 2_451_545;
const EARLIEST: i64 = -JULIAN_EPOCH;
const LATEST: i64 = 2_145_031_948;
const PAST: i64 = i32::MIN as i64;
const FUTURE: i64 = i32::MAX as i64;

// Gregorian leap years and weekdays repeat every 400 years. Shifting into
// 2000..2400 lets chrono compute calendar fields across the full SQL range.
const CYCLE: i64 = 146_097;

/// Resolve ambiguous date components according to the session's `DateStyle`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DateOrder {
    #[default]
    Mdy,
    Dmy,
    Ymd,
}

/// Display style is independent of input field order.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DateStyle {
    #[default]
    Iso,
    Postgres,
    Sql,
    German,
}

/// Compute the UTC calendar day of a supplied Unix timestamp, including before 1970.
pub fn date_from_micros(unix_micros: i64) -> i64 {
    unix_micros.div_euclid(86_400_000_000) - UNIX_DAYS
}

/// Parse using the default order. A transaction can supply its own date via
/// [`parse_date_with`] so repeated relative dates share the same reference.
pub fn parse_date(input: &str) -> Result<i64, TemporalError> {
    parse_date_with(input, DateOrder::Mdy, date_from_micros(Utc::now().timestamp_micros()))
}

/// Parse a date according to the session's order and reference day.
pub fn parse_date_with(input: &str, order: DateOrder, today: i64) -> Result<i64, TemporalError> {
    match input.trim_ascii().to_ascii_lowercase().as_str() {
        "infinity" | "+infinity" => return Ok(FUTURE),
        "-infinity" => return Ok(PAST),
        _ => {}
    }
    let result = if input.contains(':') {
        super::timestamp::date_with_clock(input, order, today)?
    } else {
        parse_fields(input, order, today)?
    };
    if !(EARLIEST..=LATEST).contains(&result) {
        return Err(TemporalError::DateRange(input.into()));
    }
    Ok(result)
}

// A TIMESTAMPTZ may have a local date just outside the DATE range. Its
// range check must follow application of the UTC offset.
pub(super) fn parse_fields(
    input: &str,
    order: DateOrder,
    today: i64,
) -> Result<i64, TemporalError> {
    let text = input.trim_ascii();
    let result = match text.to_ascii_lowercase().as_str() {
        "epoch" => -UNIX_DAYS,
        "now" | "today" => today,
        "yesterday" => {
            today.checked_sub(1).ok_or_else(|| TemporalError::DateRange(input.into()))?
        }
        "tomorrow" => today.checked_add(1).ok_or_else(|| TemporalError::DateRange(input.into()))?,
        _ => super::date_input::parse(input, text, order)?,
    };
    Ok(result)
}

/// Postgres uses the historical calendar convention in SQL, with no year zero.
pub fn make_date(year: i32, month: i32, day: i32) -> Result<i64, TemporalError> {
    let label = || format!("{year}-{month:02}-{day:02}");
    if year == 0 || year == i32::MIN {
        return Err(TemporalError::DateField(label()));
    }
    let y = year + i32::from(year < 0);
    let m = u32::try_from(month).map_err(|_| TemporalError::DateField(label()))?;
    let d = u32::try_from(day).map_err(|_| TemporalError::DateField(label()))?;
    let days = civil_days(y, m, d).ok_or_else(|| TemporalError::DateField(label()))?;
    if !(EARLIEST..=LATEST).contains(&days) {
        return Err(TemporalError::DateConstructorRange(label()));
    }
    Ok(days)
}

pub(crate) fn civil_days(year: i32, month: u32, day: u32) -> Option<i64> {
    let cycled = NaiveDate::from_ymd_opt(2000 + year.rem_euclid(400), month, day)?;
    let cycles = i64::from(year).div_euclid(400) - 5;
    let within = (cycled - DateTime::UNIX_EPOCH.date_naive()).num_days() - UNIX_DAYS;
    Some(cycles * CYCLE + within)
}

/// The date within one Gregorian cycle and its whole-year offset.
pub(crate) fn fields(days: i64) -> (NaiveDate, i64) {
    let within = days.rem_euclid(CYCLE) + UNIX_DAYS;
    let date = DateTime::UNIX_EPOCH.date_naive() + TimeDelta::days(within);
    (date, days.div_euclid(CYCLE) * 400)
}

/// Return whether a valid DATE is finite.
pub fn finite_date(days: i64) -> bool {
    !matches!(days, PAST | FUTURE)
}

/// Display a validated DATE using ISO notation.
pub fn format_date(days: i64) -> String {
    format_date_with(days, DateStyle::Iso, DateOrder::Mdy)
}

/// Display a DATE using the session's style and field ordering.
pub fn format_date_with(days: i64, style: DateStyle, order: DateOrder) -> String {
    match days {
        PAST => return "-infinity".into(),
        FUTURE => return "infinity".into(),
        _ => {}
    }
    let (date, offset) = fields(days);
    let astronomical = i64::from(date.year()) + offset;
    let (year, era) = if astronomical > 0 { (astronomical, "") } else { (1 - astronomical, " BC") };
    let (month, day) = (date.month(), date.day());
    match style {
        DateStyle::Iso => format!("{year:04}-{month:02}-{day:02}{era}"),
        DateStyle::German => format!("{day:02}.{month:02}.{year:04}{era}"),
        DateStyle::Postgres | DateStyle::Sql => {
            let sep = if style == DateStyle::Sql { '/' } else { '-' };
            let (a, b) = if order == DateOrder::Dmy { (day, month) } else { (month, day) };
            format!("{a:02}{sep}{b:02}{sep}{year:04}{era}")
        }
    }
}

/// EXTRACT returns NULL on cyclic fields of infinite dates.
pub fn extract_date(unit: &str, days: i64) -> Result<Option<String>, TemporalError> {
    let field = Unit::parse(unit, "date")?;
    let unsupported = || TemporalError::Unsupported { ty: "date", unit: unit.to_ascii_lowercase() };
    if !finite_date(days) {
        return match field {
            Unit::Day
            | Unit::Month
            | Unit::Quarter
            | Unit::Week
            | Unit::DayOfWeek
            | Unit::IsoDayOfWeek
            | Unit::DayOfYear => Ok(None),
            Unit::Year
            | Unit::Decade
            | Unit::Century
            | Unit::Millennium
            | Unit::Julian
            | Unit::IsoYear
            | Unit::Epoch => Ok(Some(if days == PAST { "-Infinity" } else { "Infinity" }.into())),
            _ => Err(unsupported()),
        };
    }
    Ok(Some(integer_field(field, days).ok_or_else(unsupported)?.to_string()))
}

pub(super) fn integer_field(field: Unit, days: i64) -> Option<i64> {
    let (date, offset) = fields(days);
    let year = i64::from(date.year()) + offset;
    let historical = |y: i64| y - i64::from(y <= 0);
    let era = |size: i64| {
        let ordinal = historical(year);
        ordinal.signum() * ((ordinal.abs() + size - 1) / size)
    };
    let value = match field {
        Unit::Year => historical(year),
        Unit::Month => i64::from(date.month()),
        Unit::Day => i64::from(date.day()),
        Unit::DayOfYear => i64::from(date.ordinal()),
        Unit::Quarter => i64::from(date.month0() / 3 + 1),
        Unit::DayOfWeek => i64::from(date.weekday().num_days_from_sunday()),
        Unit::IsoDayOfWeek => i64::from(date.weekday().number_from_monday()),
        Unit::Week => i64::from(date.iso_week().week()),
        Unit::IsoYear => historical(i64::from(date.iso_week().year()) + offset),
        Unit::Decade => year.div_euclid(10),
        Unit::Century => era(100),
        Unit::Millennium => era(1000),
        Unit::Epoch => (days + UNIX_DAYS) * 86_400,
        Unit::Julian => days + JULIAN_EPOCH,
        _ => return None,
    };
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_order_disambiguates_short_years() -> Result<(), TemporalError> {
        for (order, expected) in [
            (DateOrder::Mdy, "2003-01-02"),
            (DateOrder::Dmy, "2003-02-01"),
            (DateOrder::Ymd, "2001-02-03"),
        ] {
            assert_eq!(format_date(parse_date_with("01/02/03", order, 0)?), expected);
            for literal in ["January 8, 1999", "08-Jan-1999", "1999.008", "J2451187", "990108"] {
                assert_eq!(format_date(parse_date_with(literal, order, 0)?), "1999-01-08");
            }
        }
        assert!(matches!(parse_date("2022-13-01"), Err(TemporalError::MonthDay(_))));
        assert!(matches!(parse_date("1997-02-29"), Err(TemporalError::Range(_))));
        Ok(())
    }

    #[test]
    fn date_validates_then_discards_time_and_offset() -> Result<(), TemporalError> {
        let leap = parse_date("2000-02-29")?;
        assert_eq!(parse_date("2000-02-29T03:01:00-05")?, leap);
        assert_eq!(parse_date("2000-02-29 23:00 America/New_York")?, leap);
        assert!(matches!(parse_date("2000-02-29 99:00"), Err(TemporalError::Range(_))));
        assert!(matches!(parse_date("2000/02-01"), Err(TemporalError::Invalid { .. })));
        Ok(())
    }

    #[test]
    fn date_round_trips_across_calendar_cycles() -> Result<(), TemporalError> {
        for day in [EARLIEST, -CYCLE, -UNIX_DAYS, -1, 0, 1, CYCLE, LATEST, PAST, FUTURE] {
            assert_eq!(parse_date(&format_date(day))?, day);
        }
        assert_eq!(parse_date("4714-11-24 BC")?, EARLIEST);
        assert_eq!(parse_date("5874897-12-31")?, LATEST);
        for literal in ["4714-11-23 BC", "5874898-01-01"] {
            assert!(matches!(parse_date(literal), Err(TemporalError::DateRange(_))));
        }
        assert_eq!(format_date(make_date(-44, 3, 15)?), "0044-03-15 BC");
        assert_eq!(date_from_micros(-1), -UNIX_DAYS - 1);
        Ok(())
    }

    #[test]
    fn date_fields_observe_iso_and_historical_boundaries() -> Result<(), TemporalError> {
        for (literal, field, expected) in [
            ("2000-01-01", "isoyear", "1999"),
            ("0011-01-01 BC", "decade", "-1"),
            ("0101-12-31 BC", "century", "-2"),
            ("0001-01-01 BC", "millennium", "-1"),
            ("0001-01-01", "century", "1"),
            ("1970-01-01", "epoch", "0"),
            ("1999-01-08", "julian", "2451187"),
            ("infinity", "year", "Infinity"),
            ("-infinity", "epoch", "-Infinity"),
        ] {
            assert_eq!(extract_date(field, parse_date(literal)?)?.as_deref(), Some(expected));
        }
        assert_eq!(extract_date("month", FUTURE)?, None);
        assert_eq!(format_date_with(0, DateStyle::Postgres, DateOrder::Mdy), "01-01-2000");
        Ok(())
    }
}
