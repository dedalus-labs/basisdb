//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! TIME values count microseconds since midnight, including the 24:00 endpoint.

use super::date::{self, DateOrder};
use super::{TemporalError, unit::Unit, zone};
use bigdecimal::BigDecimal;

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = SECOND * 60;
const HOUR: i64 = MINUTE * 60;
const DAY: i64 = HOUR * 24;
const TY: &str = "time without time zone";

/// Parse a wall clock, validate an optional zone, then apply the column precision.
pub fn parse_time(input: &str, precision: u8) -> Result<i64, TemporalError> {
    let (micros, _, _) = parse_clock(input, precision)?;
    Ok(micros)
}

/// A date is relevant only when resolving a zone with transitions.
pub(super) fn parse_clock(
    input: &str,
    precision: u8,
) -> Result<(i64, Option<i64>, &str), TemporalError> {
    let text = input.trim_ascii();
    if text.eq_ignore_ascii_case("allballs") {
        return Ok((0, None, "UTC"));
    }
    let (dated, clock) = date_prefix(text, input)?;
    let clock = clock.strip_prefix(['T', 't']).unwrap_or(clock);
    let (raw, suffix) = clock.split_at(
        clock.bytes().take_while(|b| b.is_ascii_digit() || matches!(b, b':' | b'.')).count(),
    );
    let (mut h, m, s, micros) = components(raw, input)?;
    let suffix = suffix.trim_ascii();
    let meridiem = suffix.split([' ', '+', '-', '\t']).next().unwrap_or_default();
    let zone = if meridiem.eq_ignore_ascii_case("am") || meridiem.eq_ignore_ascii_case("pm") {
        if h > 12 {
            return Err(TemporalError::Range(input.into()));
        }
        h = h % 12 + 12 * i64::from(meridiem.eq_ignore_ascii_case("pm"));
        suffix[2..].trim_ascii()
    } else {
        suffix
    };
    zone::validate(zone, dated.is_some(), input)?;
    // Postgres checks both the fields and their sum before the typmod
    // adjustment. A leap second may normalize to 24:00 but never past it.
    if h > 24 || m >= 60 || s > 60 {
        return Err(TemporalError::Range(input.into()));
    }
    let time = h * HOUR + m * MINUTE + s * SECOND + micros;
    if time > DAY {
        return Err(TemporalError::Range(input.into()));
    }
    Ok((round_time(time, precision)?, dated, zone))
}

fn date_prefix<'a>(text: &'a str, input: &str) -> Result<(Option<i64>, &'a str), TemporalError> {
    if let Some((date, time)) = text.split_once(char::is_whitespace)
        && (date.bytes().filter(|b| *b == b'-').count() == 2 || date.starts_with(['J', 'j']))
        && !date.contains(':')
    {
        let day = date::parse_fields(date, DateOrder::Ymd, 0)
            .map_err(|_| TemporalError::Range(input.to_owned()))?;
        return Ok((Some(day), time.trim_start()));
    }
    Ok((None, text))
}

fn components(raw: &str, input: &str) -> Result<(i64, i64, i64, i64), TemporalError> {
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    let micros = parse_fraction(fraction, input)?;
    let digits = |s: &str| {
        if s.is_empty() {
            return Err(zone::invalid(input));
        }
        s.parse::<i64>().map_err(|_| TemporalError::Range(input.to_owned()))
    };
    if let Some((left, right)) = whole.split_once(':') {
        let first = digits(left)?;
        if let Some((minute, second)) = right.split_once(':') {
            let s = if second.is_empty() { 0 } else { digits(second)? };
            return Ok((first, digits(minute)?, s, micros));
        }
        // Per DecodeTimeCommon, a fractional two-field clock means MM:SS.s.
        return if raw.contains('.') {
            Ok((0, first, digits(right)?, micros))
        } else {
            Ok((first, digits(right)?, 0, 0))
        };
    }
    if !matches!(whole.len(), 4 | 6) {
        return Err(zone::invalid(input));
    }
    let s = if whole.len() == 6 { digits(&whole[4..])? } else { 0 };
    Ok((digits(&whole[..2])?, digits(&whole[2..4])?, s, micros))
}

// Match ParseFractionalSecond's decimal-to-double conversion and nearest-even
// rounding. The digits-only fraction yields an integer in [0, 1_000_000].
#[expect(clippy::cast_possible_truncation)]
fn parse_fraction(fraction: &str, input: &str) -> Result<i64, TemporalError> {
    if fraction.is_empty() {
        return Ok(0);
    }
    if !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return Err(zone::invalid(input));
    }
    let fraction = format!(".{fraction}").parse::<f64>().map_err(|_| zone::invalid(input))?;
    Ok((fraction * 1_000_000.0).round_ties_even() as i64)
}

/// Round to the named fractional-second precision, preserving end-of-day.
pub fn round_time(micros: i64, precision: u8) -> Result<i64, TemporalError> {
    if !(0..=DAY).contains(&micros) {
        return Err(TemporalError::Range(micros.to_string()));
    }
    // As in AdjustTimeForTypmod, precision ties round up after parsing.
    let scale = 10_i64.pow(u32::from(6 - precision.min(6)));
    Ok((micros + scale / 2) / scale * scale)
}

/// Construct a clock reading from the numeric `make_time` arguments.
#[expect(clippy::cast_possible_truncation, reason = "rounded seconds are bounded by one minute")]
pub fn make_time(hour: i32, minute: i32, second: f64) -> Result<i64, TemporalError> {
    let micros = (second * 1_000_000.0).round_ties_even();
    let error = || TemporalError::TimeField(format!("{hour}:{minute:02}:{second:02}"));
    if !(0..=24).contains(&hour)
        || !(0..60).contains(&minute)
        || !(0.0..=60_000_000.0).contains(&micros)
    {
        return Err(error());
    }
    let time = i64::from(hour) * HOUR + i64::from(minute) * MINUTE + micros as i64;
    if time > DAY {
        return Err(error());
    }
    Ok(time)
}

/// Display a validated TIME as HH:MM:SS[.ffffff], without insignificant zeroes.
pub fn format_time(micros: i64) -> String {
    let h = micros / HOUR;
    let m = micros / MINUTE % 60;
    let s = micros / SECOND % 60;
    let fraction = micros % SECOND;
    if fraction == 0 {
        return format!("{h:02}:{m:02}:{s:02}");
    }
    format!("{h:02}:{m:02}:{s:02}.{fraction:06}").trim_end_matches('0').to_owned()
}

/// Preserve Postgres's NUMERIC scale even when the fractional portion is zero.
pub fn extract_time(unit: &str, micros: i64) -> Result<String, TemporalError> {
    let (value, scale) = part(unit, micros, None)?;
    Ok(BigDecimal::new(value.into(), scale).to_plain_string())
}

/// Return the double precision field used by `date_part`.
pub fn date_part_time(unit: &str, micros: i64) -> Result<f64, TemporalError> {
    date_part(unit, micros, None)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "time values including UTC offsets use fewer than 53 bits"
)]
pub(super) fn date_part(
    unit: &str,
    micros: i64,
    offset: Option<i32>,
) -> Result<f64, TemporalError> {
    let (value, scale) = part(unit, micros, offset)?;
    Ok(match scale {
        3 => (value / SECOND) as f64 * 1000.0 + (value % SECOND) as f64 / 1000.0,
        6 if !unit.eq_ignore_ascii_case("epoch") => {
            (value / SECOND) as f64 + (value % SECOND) as f64 / 1_000_000.0
        }
        6 => value as f64 / 1_000_000.0,
        _ => value as f64,
    })
}

pub(super) fn part(
    unit: &str,
    micros: i64,
    offset: Option<i32>,
) -> Result<(i64, i64), TemporalError> {
    let ty = if offset.is_some() { "time with time zone" } else { TY };
    let seconds = i64::from(offset.unwrap_or_default());
    Ok(match Unit::parse(unit, ty)? {
        Unit::Hour => (micros / HOUR, 0),
        Unit::Minute => (micros / MINUTE % 60, 0),
        Unit::Second => (micros % MINUTE, 6),
        Unit::Millisecond => (micros % MINUTE, 3),
        Unit::Microsecond => (micros % MINUTE, 0),
        Unit::TimeZone if offset.is_some() => (seconds, 0),
        Unit::TimeZoneHour if offset.is_some() => (seconds / 3600, 0),
        Unit::TimeZoneMinute if offset.is_some() => (seconds / 60 % 60, 0),
        Unit::Epoch => (micros - seconds * SECOND, 6),
        _ => return Err(TemporalError::Unsupported { unit: unit.to_ascii_lowercase(), ty }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_inputs_preserve_wall_clock() -> Result<(), TemporalError> {
        for (literal, expected) in [
            ("00:00", "00:00:00"),
            ("01:00 PM", "13:00:00"),
            ("12:45am", "00:45:00"),
            ("123056.123450", "12:30:56.12345"),
            ("15:21.5", "00:15:21.5"),
            ("13:30:25.575401-08", "13:30:25.575401"),
            ("11:59:59.99 PM", "23:59:59.99"),
            ("02:03 PST", "02:03:00"),
            ("11:59 EDT", "11:59:00"),
            ("2003-07-07 15:36:39 America/New_York", "15:36:39"),
            ("23:59:59.9999999", "24:00:00"),
            ("23:59:60", "24:00:00"),
            ("24:00:00", "24:00:00"),
        ] {
            let time = parse_time(literal, 6)?;
            assert_eq!(format_time(time), expected, "{literal}");
            assert_eq!(parse_time(expected, 6)?, time, "{literal}");
        }
        Ok(())
    }

    #[test]
    fn precision_rounding_follows_microsecond_conversion() -> Result<(), TemporalError> {
        assert_eq!(parse_time("00:00:00.1234565", 6)?, 123_456);
        assert_eq!(parse_time("00:00:00.1234575", 6)?, 123_458);
        assert_eq!(parse_time("00:00:00.125", 2)?, 130_000);
        assert_eq!(parse_time("23:59:59.995", 2)?, DAY);
        for bad in ["24:00:00.01", "23:59:60.01", "24:01:00", "25:00:00", "01:60"] {
            assert_eq!(parse_time(bad, 0), Err(TemporalError::Range(bad.into())));
        }
        Ok(())
    }

    #[test]
    fn time_errors_distinguish_parse_range_and_zone() {
        for (literal, code) in [
            ("15:36:39 America/New_York", "22007"),
            ("21:00+16:00", "22009"),
            ("25:00:00", "22008"),
            ("12:30:59 Missing/Zone", "22023"),
            ("12:30:59.123.4", "22007"),
        ] {
            assert_eq!(parse_time(literal, 6).map_err(|e| e.sqlstate()), Err(code));
        }
    }

    #[test]
    fn fields_retain_their_numeric_scale() -> Result<(), TemporalError> {
        let time = parse_time("2020-05-26 13:30:25.575401", 6)?;
        for (field, expected) in [
            ("MICROSECOND", "25575401"),
            ("millisecond", "25575.401"),
            ("second", "25.575401"),
            ("minute", "30"),
            ("hour", "13"),
            ("epoch", "48625.575401"),
        ] {
            assert_eq!(extract_time(field, time)?, expected);
            assert_eq!(date_part_time(field, time)?.to_string(), expected);
        }
        assert_eq!(extract_time("seconds", 0)?, "0.000000");
        assert_eq!(extract_time("EPOCH", DAY)?, "86400.000000");
        assert_eq!(extract_time("day", time).map_err(|e| e.sqlstate()), Err("0A000"));
        assert_eq!(extract_time("fortnight", time).map_err(|e| e.sqlstate()), Err("22023"));
        Ok(())
    }
}
