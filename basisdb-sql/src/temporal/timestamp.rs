//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Timestamps use signed Unix microseconds throughout BasisDB. A timestamp
//! with a time zone denotes an instant, while a plain timestamp represents
//! calendar fields and must not be shifted by an explicit input offset.

use chrono::{Datelike, Weekday};

use super::date::{self, DateOrder, DateStyle};
use super::{TemporalError, date_from_micros, format_date_with, format_time, parse_time, zone};

use super::epoch::{self, PG_EPOCH, timestamp_key};
pub(super) const SECOND: i64 = 1_000_000;
pub(super) const DAY: i64 = 86_400 * SECOND;

/// Resolve a TIMESTAMP WITHOUT TIME ZONE against a transaction's clock.
pub fn parse_timestamp(input: &str, precision: u8, now: i64) -> Result<i64, TemporalError> {
    parse_timestamp_with(input, precision, now, DateOrder::Mdy, None)
}

/// Resolve a TIMESTAMP WITH TIME ZONE in a UTC session.
pub fn parse_timestamptz(input: &str, precision: u8, now: i64) -> Result<i64, TemporalError> {
    parse_timestamp_with(input, precision, now, DateOrder::Mdy, Some("UTC"))
}

/// Parse a timestamp in the specified session. `None` requests wall-clock
/// semantics. `Some` names the zone for local inputs and relative dates.
pub fn parse_timestamp_with(
    input: &str,
    precision: u8,
    now: i64,
    order: DateOrder,
    timezone: Option<&str>,
) -> Result<i64, TemporalError> {
    let ty = if timezone.is_some() { "timestamp with time zone" } else { "timestamp" };
    let text = input.trim_ascii();
    match text.to_ascii_lowercase().as_str() {
        "epoch" => return Ok(0),
        "infinity" | "+infinity" => return Ok(i64::MAX),
        "-infinity" => return Ok(i64::MIN),
        "now" => return round_timestamp(now, precision),
        _ => {}
    }
    let session = timezone.unwrap_or("UTC");
    let decoded = decode(text, order, now, session).map_err(|error| match error {
        TemporalError::Invalid { .. } => TemporalError::Invalid { ty, input: input.to_owned() },
        TemporalError::Range(_) => TemporalError::Range(input.to_owned()),
        TemporalError::TimeZone(name) => TemporalError::TimeZone(name.to_ascii_lowercase()),
        TemporalError::MonthDay(_) => TemporalError::MonthDay(input.to_owned()),
        TemporalError::DateRange(_) | TemporalError::TimestampOverflow => {
            TemporalError::TimestampRange(input.into())
        }
        other => other,
    })?;
    let (civil, displacement) = decoded;
    let displacement = if timezone.is_some() { i128::from(displacement) } else { 0 };
    let utc = epoch::encode(timestamp_key(civil) - displacement * i128::from(SECOND))
        .map_err(|_| TemporalError::TimestampRange(input.to_owned()))?;
    round_timestamp(utc, precision)
}

/// Round away from the Postgres epoch on a tie. Epoch-relative arithmetic
/// needs a wider intermediate near the largest representable Unix instant.
pub fn round_timestamp(micros: i64, precision: u8) -> Result<i64, TemporalError> {
    if !finite_timestamp(micros) || precision >= 6 {
        return Ok(micros);
    }
    let unit = 10_i128.pow(u32::from(6 - precision));
    let relative = timestamp_key(micros) - i128::from(PG_EPOCH);
    let rounded = (relative.abs() + unit / 2) / unit * unit * relative.signum();
    epoch::encode(rounded + i128::from(PG_EPOCH))
}

/// The two extreme values are the wire and storage infinity sentinels.
pub fn finite_timestamp(micros: i64) -> bool {
    !matches!(micros, i64::MIN | i64::MAX)
}

fn decode(
    text: &str,
    order: DateOrder,
    now: i64,
    session: &str,
) -> Result<(i64, i32), TemporalError> {
    let input = Fields::split(text)?;
    let today = date_from_micros(local_timestamp(now, session)?);
    let days = date::parse_fields(&input.calendar.join(" "), order, today)?;
    if !date::finite_date(days) {
        return Err(zone::invalid(text));
    }
    let clock = if input.clock.is_empty() {
        input.fraction.unwrap_or_default()
    } else {
        parse_time(&input.clock, 6)?
    };
    let civil =
        epoch::wall(i128::from(days + date::UNIX_DAYS) * i128::from(DAY) + i128::from(clock))?;
    let offset = zone::resolve(input.zone, civil, session, text)?;
    Ok((civil, offset + i32::from(input.daylight) * 3600))
}

pub(super) fn midnight(days: i64) -> Result<i64, TemporalError> {
    epoch::encode((i128::from(days) + i128::from(date::UNIX_DAYS)) * i128::from(DAY))
}

// DATE validates but discards a supplied wall clock and its zone.
pub(super) fn date_with_clock(
    text: &str,
    order: DateOrder,
    today: i64,
) -> Result<i64, TemporalError> {
    let invalid = || TemporalError::Invalid { ty: "date", input: text.to_owned() };
    let fields = Fields::split(text).map_err(|_| invalid())?;
    if fields.clock.is_empty() {
        return Err(invalid());
    }
    parse_time(&fields.clock, 6).map_err(|e| match e {
        TemporalError::Range(_) => TemporalError::Range(text.into()),
        _ => invalid(),
    })?;
    zone::validate(fields.zone, true, text)?;
    date::parse_fields(&fields.calendar.join(" "), order, today)
}

#[derive(Default)]
struct Fields<'a> {
    calendar: Vec<&'a str>,
    clock: String,
    zone: &'a str,
    daylight: bool,
    fraction: Option<i64>,
}

impl<'a> Fields<'a> {
    fn split(text: &'a str) -> Result<Self, TemporalError> {
        let mut fields = Self::default();
        if text.len() > 128 {
            return Err(zone::invalid(text));
        }
        for (i, word) in text.split_ascii_whitespace().enumerate() {
            if i == 0 && word.trim_end_matches(',').parse::<Weekday>().is_ok() {
                continue;
            }
            let word = fields.split_iso(word);
            if word
                .strip_prefix(['J', 'j'])
                .is_some_and(|s| s.starts_with(|c: char| c.is_ascii_digit()))
            {
                fields.julian(word, text)?;
                continue;
            }
            if let Some((date, _)) = word.split_once('+')
                && date.starts_with(|c: char| c.is_ascii_digit())
                && !date.contains(':')
                && (date.contains('-') || date.len() == 8)
            {
                fields.calendar.push(date);
                fields.set_zone(&word[date.len()..], text)?;
                continue;
            }
            let lower = word.to_ascii_lowercase();
            if matches!(lower.as_str(), "epoch" | "now") {
                return Err(zone::invalid(text));
            }
            if lower == "allballs" {
                fields.clock("000000", text)?;
                fields.set_zone("UTC", text)?;
            } else if lower == "dst"
                && !fields.daylight
                && super::abbreviations::fixed(&fields.zone.to_ascii_uppercase()).is_some()
            {
                fields.daylight = true;
            } else if matches!(lower.as_str(), "am" | "pm") && !fields.clock.is_empty() {
                fields.clock.push(' ');
                fields.clock.push_str(word);
            } else if word.starts_with(['-', '+']) {
                fields.set_zone(word, text)?;
            } else if word.starts_with(|c: char| c.is_ascii_digit())
                && (word.contains(':')
                    || (fields.calendar.len() == 1
                        && matches!(word.bytes().take_while(u8::is_ascii_digit).count(), 4 | 6)))
            {
                fields.clock(word, text)?;
            } else if !fields.calendar.is_empty() && is_zone(word) {
                fields.set_zone(word, text)?;
            } else if let Some((year, month, day)) = compact_month(word) {
                fields.calendar.extend([year, month, day]);
            } else {
                fields.calendar.push(word);
            }
        }
        Ok(fields)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "a Julian fraction is strictly less than one day"
    )]
    fn julian(&mut self, word: &'a str, text: &str) -> Result<(), TemporalError> {
        let split = word.find(['+', '-']).unwrap_or(word.len());
        let (date, suffix) = word.split_at(split);
        if let Some((day, fraction)) = date.split_once('.') {
            if !self.clock.is_empty()
                || fraction.is_empty()
                || !fraction.bytes().all(|c| c.is_ascii_digit())
            {
                return Err(zone::invalid(text));
            }
            let fraction =
                format!(".{fraction}").parse::<f64>().map_err(|_| zone::invalid(text))?;
            self.fraction = Some((fraction * 86_400_000_000.0) as i64);
            self.calendar.push(day);
        } else {
            self.calendar.push(date);
        }
        if !suffix.is_empty() {
            self.set_zone(suffix, text)?;
        }
        Ok(())
    }

    fn split_iso(&mut self, word: &'a str) -> &'a str {
        if let Some((day, time)) = word.split_once(['T', 't'])
            && day.starts_with(|c: char| c.is_ascii_digit() || matches!(c, 'J' | 'j'))
            && time.starts_with(|c: char| c.is_ascii_digit())
        {
            self.calendar.push(day);
            return time;
        }
        word
    }

    fn set_zone(&mut self, zone: &'a str, input: &str) -> Result<(), TemporalError> {
        if !self.zone.is_empty() {
            return Err(zone::invalid(input));
        }
        if zone.starts_with(['-', '+']) {
            zone::validate(zone, true, input)?;
        }
        self.zone = zone;
        Ok(())
    }

    fn clock(&mut self, word: &'a str, input: &str) -> Result<(), TemporalError> {
        if !self.clock.is_empty() || self.fraction.is_some() {
            return Err(zone::invalid(input));
        }
        let n = word.bytes().take_while(|b| b.is_ascii_digit() || matches!(b, b':' | b'.')).count();
        let (raw, suffix) = word.split_at(n);
        self.clock.push_str(raw);
        if suffix.eq_ignore_ascii_case("am") || suffix.eq_ignore_ascii_case("pm") {
            self.clock.push_str(suffix);
        } else if !suffix.is_empty() {
            self.set_zone(suffix, input)?;
        }
        Ok(())
    }
}

fn is_zone(word: &str) -> bool {
    word.starts_with(|c: char| c.is_ascii_alphabetic())
        && !word.eq_ignore_ascii_case("bc")
        && !word.eq_ignore_ascii_case("ad")
        && word.parse::<chrono::Month>().is_err()
}

fn compact_month(word: &str) -> Option<(&str, &str, &str)> {
    let i = word.find(|c: char| c.is_ascii_alphabetic())?;
    let end = i + 3;
    if i == 0 || end >= word.len() {
        return None;
    }
    let month = word.get(i..end)?;
    month.parse::<chrono::Month>().ok()?;
    (word[..i].bytes().all(|b| b.is_ascii_digit())
        && word[end..].bytes().all(|b| b.is_ascii_digit()))
    .then_some((&word[..i], month, &word[end..]))
}

/// Convert an instant into the local calendar fields in a named zone.
pub fn local_timestamp(utc: i64, zone: &str) -> Result<i64, TemporalError> {
    if !finite_timestamp(utc) {
        return Ok(utc);
    }
    let (offset, _) = zone::observed(zone, utc)?;
    epoch::wall(timestamp_key(utc) + i128::from(offset) * i128::from(SECOND))
}

/// Interpret a wall clock in a zone using Postgres's gap/fold rules.
pub fn utc_timestamp(civil: i64, zone: &str) -> Result<i64, TemporalError> {
    if !finite_timestamp(civil) {
        return Ok(civil);
    }
    if zone.starts_with(|c: char| c.is_ascii_digit()) {
        return Err(TemporalError::NumericZone(zone.to_owned()));
    }
    let offset = zone::resolve(zone, civil, "UTC", zone).map_err(|error| match error {
        TemporalError::Displacement(_) => TemporalError::NumericZoneRange(zone.to_owned()),
        TemporalError::Invalid { .. } => TemporalError::TimeZone(zone.to_owned()),
        other => other,
    })?;
    epoch::encode(timestamp_key(civil) - i128::from(offset) * i128::from(SECOND))
}

/// Format a plain TIMESTAMP, retaining only significant fractional digits.
pub fn format_timestamp(micros: i64) -> String {
    display(micros, DateStyle::Iso, DateOrder::Mdy, "")
}

/// Format an instant with the explicit UTC suffix.
pub fn format_timestamptz(micros: i64) -> String {
    display(micros, DateStyle::Iso, DateOrder::Mdy, "+00")
}

/// Render the session's calendar style and optional display zone.
pub fn format_timestamp_with(
    micros: i64,
    style: DateStyle,
    order: DateOrder,
    timezone: Option<&str>,
) -> Result<String, TemporalError> {
    let Some(name) = timezone.filter(|_| finite_timestamp(micros)) else {
        return Ok(display(micros, style, order, ""));
    };
    let (offset, abbr) = zone::observed(name, micros)?;
    let local = epoch::wall(timestamp_key(micros) + i128::from(offset) * i128::from(SECOND))?;
    let suffix = if style == DateStyle::Iso { iso_zone(offset) } else { format!(" {abbr}") };
    Ok(display(local, style, order, &suffix))
}

pub(super) fn iso_zone(offset: i32) -> String {
    let sign = if offset < 0 { '-' } else { '+' };
    let n = offset.unsigned_abs();
    let (h, m, s) = (n / 3600, n / 60 % 60, n % 60);
    match (m, s) {
        (0, 0) => format!("{sign}{h:02}"),
        (_, 0) => format!("{sign}{h:02}:{m:02}"),
        _ => format!("{sign}{h:02}:{m:02}:{s:02}"),
    }
}

fn display(micros: i64, style: DateStyle, order: DateOrder, suffix: &str) -> String {
    match micros {
        i64::MIN => return "-infinity".to_owned(),
        i64::MAX => return "infinity".to_owned(),
        _ => {}
    }
    let (days, micros) = epoch::split(micros);
    let clock = format_time(micros);
    let (date, cycles) = date::fields(days);
    let year = cycles + i64::from(date.year());
    let era = if year <= 0 { " BC" } else { "" };
    if style == DateStyle::Postgres {
        let picture = if order == DateOrder::Dmy { "%a %d %b" } else { "%a %b %d" };
        let y = if year <= 0 { 1 - year } else { year };
        return format!("{} {clock} {y:04}{suffix}{era}", date.format(picture));
    }
    let formatted = format_date_with(days, style, order);
    let day = formatted.trim_end_matches(" BC");
    format!("{day} {clock}{suffix}{era}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::{date_trunc, extract_timestamp};

    #[test]
    fn timestamp_and_instant_apply_distinct_zone_rules() -> Result<(), TemporalError> {
        let plain = parse_timestamp("Mon Feb 10 17:32:01 1997 PST", 6, 0)?;
        let instant = parse_timestamptz("1997-02-10 17:32:01-0800", 6, 0)?;
        assert_eq!(format_timestamp(plain), "1997-02-10 17:32:01");
        assert_eq!(format_timestamptz(instant), "1997-02-11 01:32:01+00");
        assert_eq!(instant, utc_timestamp(plain, "America/Los_Angeles")?);
        assert_eq!(plain, local_timestamp(instant, "America/Los_Angeles")?);
        assert_eq!(
            format_timestamp_with(
                instant,
                DateStyle::Postgres,
                DateOrder::Mdy,
                Some("America/Los_Angeles")
            )?,
            "Mon Feb 10 17:32:01 1997 PST"
        );
        for text in [
            "19970210 173201 -0800",
            "1997.041 17:32:01 PST",
            "Feb 10 5:32:01PM 1997 -08",
            "1997-02-11T01:32:01Z",
        ] {
            assert_eq!(parse_timestamptz(text, 6, 0)?, instant, "{text}");
        }
        Ok(())
    }

    #[test]
    fn zone_gaps_and_folds_follow_postgres_disambiguation() -> Result<(), TemporalError> {
        for (local, utc) in [
            ("2025-03-09 02:15:00 America/New_York", "2025-03-09 07:15:00+00"),
            ("2025-11-02 01:15:00 America/New_York", "2025-11-02 06:15:00+00"),
            ("2011-03-27 02:00:00 Europe/Moscow", "2011-03-26 23:00:00+00"),
            ("2011-03-27 02:00:00 MSK", "2011-03-26 22:00:00+00"),
        ] {
            assert_eq!(format_timestamptz(parse_timestamptz(local, 6, 0)?), utc);
        }
        Ok(())
    }

    #[test]
    fn time_boundaries_include_carries_and_era_crossings() -> Result<(), TemporalError> {
        let boundary = parse_timestamp("4714-11-24 BC", 6, 0)?;
        assert_eq!(boundary, -(date::JULIAN_EPOCH - date::UNIX_DAYS) * DAY);
        assert_eq!(parse_timestamptz("4714-11-23 16:00:00-08 BC", 6, 0)?, boundary);
        assert!(parse_timestamp("4714-11-23 23:59:59 BC", 6, 0).is_err());
        assert_eq!(parse_timestamp("1999-12-31 24:00:00", 6, 0)?, PG_EPOCH);
        assert_eq!(round_timestamp(PG_EPOCH - 500_000, 0)?, PG_EPOCH - SECOND);
        assert_eq!(round_timestamp(PG_EPOCH + 500_000, 0)?, PG_EPOCH + SECOND);
        let truncated = date_trunc("century", parse_timestamp("0055-08-10 BC", 6, 0)?, None)?;
        assert_eq!(format_timestamp(truncated), "0100-01-01 00:00:00 BC");
        assert_eq!(extract_timestamp("epoch", -1, None)?.as_deref(), Some("-0.000001"));
        assert_eq!(extract_timestamp("day", i64::MAX, None)?, None);
        assert_eq!(extract_timestamp("year", i64::MIN, None)?.as_deref(), Some("-Infinity"));
        Ok(())
    }
}
