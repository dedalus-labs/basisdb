//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Timestamps are microseconds since 1970-01-01 00:00:00 UTC on the
//! proleptic Gregorian calendar. The range starts where Postgres's does, at
//! 4714-11-24 BC, and ends where a signed 64-bit count from 1970 does, at
//! 294247-01-10, 30 years before Postgres's end. The session time zone is
//! UTC, so text without an offset names a UTC instant, and output always
//! carries `+00`.

use std::time::{SystemTime, UNIX_EPOCH};

const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
/// Postgres parses into a fixed buffer and refuses input whose non-space
/// characters overflow it, at about 150. Refusing past 128 stays within it.
const MAX_TEXT_BYTES: usize = 128;

/// Postgres's largest UTC offset is 15:59:59.
const MAX_OFFSET_HOURS: i64 = 15;

/// The first representable instant, Julian day 0.
fn min_micros() -> i64 {
    days_from_civil(-4713, 11, 24) * DAY
}

/// The current instant.
#[expect(clippy::disallowed_types, reason = "SQL now() reads the wall clock")]
pub(crate) fn now_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_micros()).unwrap_or(i64::MAX),
        Err(before) => i64::try_from(before.duration().as_micros()).map_or(i64::MIN, |n| -n),
    }
}

/// A `timestamptz` literal. An offset is optional and defaults to UTC.
pub(crate) fn parse_timestamptz(text: &str) -> Option<i64> {
    parse(text, true)
}

/// A `timestamp` literal. Postgres ignores any zone it carries.
pub(crate) fn parse_timestamp(text: &str) -> Option<i64> {
    parse(text, false)
}

/// Postgres text output: a whole second prints no fraction, a fraction
/// drops trailing zeros, and years before 1 print as BC.
pub(crate) fn format(micros: i64, with_zone: bool) -> String {
    let (civil_year, month, day) = civil_from_days(micros.div_euclid(DAY));
    let clock = micros.rem_euclid(DAY);
    let hour = clock / 3_600 / SECOND;
    let minute = clock / 60 / SECOND % 60;
    let second = clock / SECOND % 60;
    let (year, bc) = if civil_year <= 0 { (1 - civil_year, true) } else { (civil_year, false) };
    let mut text = format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}");
    let fraction = clock % SECOND;
    if fraction != 0 {
        text.push('.');
        text.push_str(format!("{fraction:06}").trim_end_matches('0'));
    }
    if with_zone {
        text.push_str("+00");
    }
    if bc {
        text.push_str(" BC");
    }
    text
}

/// Days since 1970-01-01 of a proleptic Gregorian date with an astronomical
/// year, where year 0 is 1 BC.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

struct Cursor<'a> {
    text: &'a [u8],
    at: usize,
}

impl Cursor<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        self.at += usize::from(found);
        found
    }

    fn spaces(&mut self) -> bool {
        let start = self.at;
        while self.peek().is_some_and(|b| b.is_ascii_whitespace()) {
            self.at += 1;
        }
        self.at > start
    }

    /// Between `min` and `max` ASCII digits, as text.
    fn digits(&mut self, min: usize, max: usize) -> Option<&[u8]> {
        let start = self.at;
        while self.at - start < max && self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.at += 1;
        }
        (self.at - start >= min).then(|| &self.text[start..self.at])
    }

    fn number(&mut self, min: usize, max: usize) -> Option<i64> {
        self.digits(min, max)?
            .iter()
            .try_fold(0i64, |n, b| n.checked_mul(10)?.checked_add(i64::from(b - b'0')))
    }

    /// A whole word, case ignored: `Z` does not match the start of `ZBC`.
    fn word(&mut self, word: &str) -> bool {
        let end = self.at + word.len();
        let found =
            self.text.get(self.at..end).is_some_and(|w| w.eq_ignore_ascii_case(word.as_bytes()))
                && !self.text.get(end).is_some_and(u8::is_ascii_alphabetic);
        if found {
            self.at = end;
        }
        found
    }
}

/// Fractional-second digits in microseconds, rounded as Postgres rounds them:
/// `rint(strtod(".digits") * 1e6)` in binary floating point, so a decimal tie
/// can round either way. The result can be a whole second.
#[expect(clippy::cast_possible_truncation, reason = "the rounded value lies in 0..=1_000_000")]
fn fraction_micros(digits: &[u8]) -> i64 {
    let mut text = String::with_capacity(digits.len() + 2);
    text.push_str("0.");
    text.extend(digits.iter().map(|b| char::from(*b)));
    let fraction: f64 = text.parse().unwrap_or(0.0);
    (fraction * 1e6).round_ties_even() as i64
}

/// `Z`, `UTC`, or a sign and `H`, `HH`, `HMM`, `HHMM`, `HH:MM` or
/// `HH:MM:SS`, read as Postgres's `DecodeTimezone` reads them: digits run
/// together are hours and minutes, never seconds, and a field left empty
/// after a colon is zero. A sign must follow a clock or whitespace, since
/// Postgres reads `2024-01-01-02` as a malformed date.
fn offset_seconds(cursor: &mut Cursor<'_>, signed: bool) -> Result<Option<i64>, Malformed> {
    if cursor.word("utc") || cursor.word("z") {
        return Ok(Some(0));
    }
    let sign = match cursor.peek() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return Ok(None),
    };
    if !signed {
        return Err(Malformed);
    }
    cursor.at += 1;
    cursor.spaces();
    let start = cursor.at;
    let mut hours = cursor.number(1, usize::MAX).ok_or(Malformed)?;
    let (mut minutes, mut seconds) = (0, 0);
    if cursor.eat(b':') {
        minutes = cursor.number(0, usize::MAX).ok_or(Malformed)?;
        if cursor.eat(b':') {
            seconds = cursor.number(0, usize::MAX).ok_or(Malformed)?;
        }
    } else if cursor.at - start > 2 {
        minutes = hours % 100;
        hours /= 100;
    }
    if hours <= MAX_OFFSET_HOURS && minutes < 60 && seconds < 60 {
        Ok(Some(sign * (hours * 3_600 + minutes * 60 + seconds)))
    } else {
        Err(Malformed)
    }
}

/// An offset that starts like one but is not valid.
struct Malformed;

/// `YYYY-MM-DD[( |T)H:M[:S[.fraction]]][ offset][ BC|AD]`, where any ASCII
/// whitespace may stand for a space. A year has at least four digits, so
/// two-digit year rules never apply. Postgres reads more forms than these,
/// such as textual months, zone names and fields in another order; this
/// parser rejects those rather than reading any text differently.
fn parse(text: &str, with_zone: bool) -> Option<i64> {
    if text.bytes().filter(|b| !b.is_ascii_whitespace()).count() > MAX_TEXT_BYTES {
        return None;
    }
    let mut cursor = Cursor { text: text.trim_ascii().as_bytes(), at: 0 };
    let year = cursor.number(4, 6)?;
    cursor.eat(b'-').then_some(())?;
    let month = cursor.number(1, 2)?;
    cursor.eat(b'-').then_some(())?;
    let day = cursor.number(1, 2)?;
    let (mut hour, mut minute, mut second, mut fraction) = (0, 0, 0, 0);
    // A `T` promises a clock; whitespace only allows one.
    let mut spaced = cursor.spaces();
    let promised = cursor.eat(b'T') || cursor.eat(b't');
    spaced |= cursor.spaces();
    let clock_follows = cursor.peek().is_some_and(|b| b.is_ascii_digit());
    if promised && !clock_follows {
        return None;
    }
    if clock_follows && !(promised || spaced) {
        return None;
    }
    if clock_follows {
        hour = cursor.number(1, 2)?;
        cursor.eat(b':').then_some(())?;
        minute = cursor.number(1, 2)?;
        if cursor.eat(b':') {
            second = cursor.number(1, 2)?;
            if cursor.eat(b'.') {
                fraction = fraction_micros(cursor.digits(0, usize::MAX)?);
            }
        }
    }
    let signed = cursor.spaces() || clock_follows || spaced;
    let offset = offset_seconds(&mut cursor, signed).ok()?;
    cursor.spaces();
    let bc = cursor.word("bc");
    if !bc {
        cursor.word("ad");
    }
    if cursor.at != cursor.text.len()
        || year == 0
        || !(1..=12).contains(&month)
        || !(1..=days_in_month(if bc { 1 - year } else { year }, month)).contains(&day)
    {
        return None;
    }
    let year = if bc { 1 - year } else { year };
    let days = days_from_civil(year, month, day);
    // Postgres's `time_overflows`: the clock may reach 24:00:00, no further.
    let clock = ((hour * 60 + minute) * 60 + second) * SECOND + fraction;
    if minute > 59 || second > 60 || clock > DAY {
        return None;
    }
    let zone = if with_zone { offset.unwrap_or(0) * SECOND } else { 0 };
    let micros = i128::from(days) * i128::from(DAY) + i128::from(clock - zone);
    i64::try_from(micros).ok().filter(|n| *n >= min_micros())
}

#[cfg(test)]
mod tests {
    use super::{format, min_micros, parse_timestamp, parse_timestamptz};

    /// The last representable instant, 294247-01-10 04:00:54.775807.
    fn max_micros() -> i64 {
        i64::MAX
    }

    const NOON: i64 = 1_704_110_400_000_000;

    #[test]
    fn print_like_postgres() {
        for (micros, zone, text) in [
            (0, true, "1970-01-01 00:00:00+00"),
            (500_000, true, "1970-01-01 00:00:00.5+00"),
            (1, false, "1970-01-01 00:00:00.000001"),
            (-1, false, "1969-12-31 23:59:59.999999"),
            (min_micros(), true, "4714-11-24 00:00:00+00 BC"),
            (max_micros(), false, "294247-01-10 04:00:54.775807"),
        ] {
            assert_eq!(format(micros, zone), text);
        }
    }

    #[test]
    fn read_offsets_or_assume_utc() {
        for text in [
            "2024-01-01T12:00:00Z",
            "2024-01-01 12:00:00+00",
            "2024-01-01 12:00:00 UTC",
            "2024-01-01 14:00:00+02:00",
            "2024-01-01 14:00:00 +0200",
            "2024-01-01 10:30:00-01:30",
            "2024-01-01 12:00:00",
            " 2024-01-01 12:00:00.000 ",
            "2024-01-01 12:00",
            "2024-01-01T 12:00",
            "2024-01-01 13:23:00+123",
            "2024-01-01 12:05:00+00000005",
            "2024-01-01\t12:00",
            "2024-01-01 T 12:00",
            "2024-01-01 t12:00",
            "2024-01-01 12:0:0.",
            "2024-01-01 13:00:00+ 01:",
            "2024-01-01 13:00:00+01:00:",
        ] {
            assert_eq!(parse_timestamptz(text), Some(NOON), "{text}");
        }
        // A plain timestamp ignores the zone, as Postgres does.
        for text in ["2024-01-01 12:00:00", "2024-01-01 12:00:00Z", "2024-01-01 12:00:00+05"] {
            assert_eq!(parse_timestamp(text), Some(NOON), "{text}");
        }
        assert_eq!(parse_timestamptz("2024-01-01"), Some(NOON - 12 * 3_600_000_000));
        assert_eq!(parse_timestamptz("2024-01-01 -12"), Some(NOON));
    }

    #[test]
    fn round_fractions_and_normalize_clock_edges() {
        let at = |text: &str| parse_timestamptz(text);
        assert_eq!(at("1969-12-31 23:59:59.9999991+00"), Some(-1));
        assert_eq!(at("1970-01-01 00:00:00.0000005+00"), Some(0));
        assert_eq!(at("1970-01-01 00:00:00.0000015+00"), Some(2));
        assert_eq!(at("1970-01-01 00:00:00.00000051+00"), Some(1));
        assert_eq!(at("1969-12-31 23:59:59.9999995+00"), Some(0));
        // Postgres rounds the binary double nearest the decimal digits.
        assert_eq!(at("1970-01-01 00:00:00.0001255+00"), Some(125));
        assert_eq!(at("2024-01-01 11:59:60+00"), Some(NOON));
        assert_eq!(at("2024-01-01 11:59:60.5+00"), Some(NOON + 500_000));
        assert_eq!(at("2023-12-31 24:00:00+00"), at("2024-01-01 00:00:00+00"));
    }

    #[test]
    fn refuse_what_postgres_refuses() {
        for text in [
            "noon",
            "0000-01-01",
            "24-01-01",
            "2024-13-01",
            "2023-02-29",
            "2024-01-01 24:00:01",
            "2024-01-01 12:60:00",
            "2024-01-01 12:00:61",
            "2024-01-01 12:00:00+23",
            "2024-01-01 12:00:00+16",
            "2024-01-01 12:00:00+1560",
            "2024-01-01 12:00:00+023045",
            "2024-01-01 12:00:00+0230:45",
            "2024-01-01 23:59:60.1",
            "2024-01-01 24:00:00.1",
            "2024-01-01T",
            "2024-01-01-02",
            "2024-01-01 12:00:00ZBC",
            "2024-01-01 12:00:00 zulu",
            "2024-01-01 12:00:00+01Z",
            "2024-01-01 12:00:00+",
            "2024-01-01 12 :00",
            &format!("2024-01-01 12:00:00.{}Z", "1".repeat(129)),
            &format!("2024-01-01 12:00+{}", "0".repeat(140)),
            "2024-01-01 12:00:00 junk",
            "4714-11-23 23:59:59 BC",
            "294247-01-10 04:00:54.775808",
            "294277-01-01 00:00:00",
            "999999-01-01 00:00:00",
        ] {
            assert_eq!(parse_timestamptz(text), None, "{text}");
        }
        assert!(parse_timestamptz("2024-02-29").is_some());
        assert!(parse_timestamptz("2024-01-01 12:00:00+15:59").is_some());
        // Only the instant must be in range, not the local date it was read in.
        assert_eq!(parse_timestamptz("4714-11-23 23:00:00-01 BC"), Some(min_micros()));
        assert_eq!(parse_timestamptz("4714-11-24 00:00:00+01 BC"), None);
        assert_eq!(parse_timestamp("4714-11-23 23:00:00-01 BC"), None);
    }

    #[test]
    fn round_trip_the_whole_range() {
        for micros in [
            min_micros(),
            -62_135_596_800_000_001,
            -1,
            0,
            NOON + 123_456,
            253_402_300_799_000_000,
            max_micros(),
        ] {
            assert_eq!(parse_timestamptz(&format(micros, true)), Some(micros), "{micros}");
            assert_eq!(parse_timestamp(&format(micros, false)), Some(micros), "{micros}");
        }
    }
}
