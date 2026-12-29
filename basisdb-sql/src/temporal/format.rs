//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! PostgreSQL timestamp format pictures, following formatting.c's date-time
//! keywords. A prefix or ordinal suffix modifies one field only.

use crate::interval::Interval;
use chrono::{Datelike, NaiveDate};

use super::timestamp::SECOND;
use super::{TemporalError, date, epoch, finite_timestamp, timestamp_key, zone};

/// Longer keywords precede their prefixes, e.g. an ISO day of year
/// consumes IDDD before ID or I can match.
const WORDS: &[&str] = &[
    "A.D.", "A.M.", "AD", "AM", "B.C.", "BC", "CC", "DAY", "DDD", "DD", "DY", "D", "FF1", "FF2",
    "FF3", "FF4", "FF5", "FF6", "FX", "HH24", "HH12", "HH", "IDDD", "ID", "IW", "IYYY", "IYY",
    "IY", "I", "J", "MI", "MM", "MONTH", "MON", "MS", "OF", "P.M.", "PM", "Q", "RM", "SSSSS",
    "SSSS", "SS", "TZH", "TZM", "TZ", "US", "WW", "W", "Y,YYY", "YYYY", "YYY", "YY", "Y",
];

/// Format a finite timestamp in the selected session zone. SQL handles
/// infinite timestamps and empty pictures as NULL before calling this.
///
/// # Errors
/// A time zone must be resolvable and the local instant must fit in microseconds.
pub fn to_char(micros: i64, zone: Option<&str>, pattern: &str) -> Result<String, TemporalError> {
    if !finite_timestamp(micros) {
        return Err(TemporalError::TimestampOverflow);
    }
    let (offset, abbreviation) = match zone {
        Some(name) => zone::observed(name, micros)?,
        None => (0, String::new()),
    };
    let local = epoch::wall(timestamp_key(micros) + i128::from(offset) * i128::from(SECOND))?;
    let (days, clock) = epoch::split(local);
    let (date, years) = date::fields(days);
    let picture = Picture {
        date,
        years,
        julian: days + date::JULIAN_EPOCH,
        seconds: clock / SECOND,
        fraction: clock % SECOND,
        offset,
        abbreviation,
    };
    render(pattern, |field| Ok(picture.field(field)))
}

/// Names and day-of-week come from the date's Gregorian cycle. The year
/// displacement applies equally to its civil and ISO week-numbering years.
struct Picture {
    date: NaiveDate,
    years: i64,
    julian: i64,
    seconds: i64,
    fraction: i64,
    offset: i32,
    abbreviation: String,
}

fn keyword(input: &str) -> Option<&'static str> {
    WORDS.iter().copied().find(|word| {
        let Some(text) = input.get(..word.len()) else { return false };
        text == *word
            || (text.eq_ignore_ascii_case(word)
                && (matches!(text, "Day" | "Dy" | "Month" | "Mon")
                    || !text.bytes().any(|b| b.is_ascii_uppercase())))
    })
}

struct Field<'a> {
    word: &'static str,
    raw: &'a str,
    prefix: Option<&'a str>,
    suffix: Option<&'a str>,
}

fn render(
    mut rest: &str,
    mut field: impl FnMut(&Field<'_>) -> Result<String, TemporalError>,
) -> Result<String, TemporalError> {
    let mut output = String::with_capacity(rest.len());
    let mut quoted = false;
    while let Some(ch) = rest.chars().next() {
        if ch == '"' {
            quoted = !quoted;
            rest = &rest[1..];
            continue;
        }
        if quoted || (ch == '\\' && rest.starts_with("\\\"")) {
            let mut chars = rest.chars();
            if ch == '\\' {
                chars.next();
            }
            if let Some(literal) = chars.next() {
                output.push(literal);
            }
            rest = chars.as_str();
            continue;
        }
        let prefix = rest.get(..2).filter(|p| matches!(*p, "FM" | "fm" | "TM" | "tm"));
        if prefix.is_some() {
            rest = &rest[2..];
        }
        let Some(word) = keyword(rest) else {
            if let Some(literal) = rest.chars().next() {
                output.push(literal);
                rest = &rest[literal.len_utf8()..];
            }
            continue;
        };
        let (raw, tail) = rest.split_at(word.len());
        let suffix = tail.get(..2).filter(|p| matches!(*p, "TH" | "th" | "SP"));
        rest = if suffix.is_some() { &tail[2..] } else { tail };
        output.push_str(&field(&Field { word, raw, prefix, suffix })?);
    }
    Ok(output)
}

impl Field<'_> {
    fn decimal(&self, value: i64, width: usize) -> String {
        let width = if matches!(self.prefix, Some("FM" | "fm")) { 0 } else { width };
        format!("{value:0width$}{}", ordinal(value, self.suffix))
    }

    fn grouped(&self, year: i64) -> String {
        format!("{},{:03}{}", year / 1000, year % 1000, ordinal(year, self.suffix))
    }

    fn fraction(&self, micros: i64) -> Option<String> {
        let n = fraction_digits(self.word)?;
        let value = micros / 10_i64.pow(6 - n);
        Some(format!("{value:0width$}{}", ordinal(value, self.suffix), width = n as usize))
    }
}

impl Picture {
    fn field(&self, field: &Field<'_>) -> String {
        if let Some((value, width)) = self.number(field.word) {
            field.decimal(value, width)
        } else if field.word == "Y,YYY" {
            field.grouped(historical(self.year()))
        } else if let Some(fraction) = field.fraction(self.fraction) {
            fraction
        } else {
            self.text(field.word, field.raw, field.prefix)
        }
    }

    fn year(&self) -> i64 {
        i64::from(self.date.year()) + self.years
    }

    fn number(&self, word: &str) -> Option<(i64, usize)> {
        let date = self.date;
        let hour = self.seconds / 3600;
        let iso = date.iso_week();
        let weekday = i64::from(date.weekday().number_from_monday());
        Some(match word {
            "YYYY" | "YYY" | "YY" | "Y" => year_digits(historical(self.year()), word.len()),
            "IYYY" | "IYY" | "IY" | "I" => {
                year_digits(historical(i64::from(iso.year()) + self.years), word.len())
            }
            "CC" if self.year() <= 0 => (self.year() / 100 - 1, 3),
            "CC" => ((self.year() - 1) / 100 + 1, 2),
            "MM" => (i64::from(date.month()), 2),
            "Q" => (i64::from(date.month0()) / 3 + 1, 1),
            "WW" => (i64::from(date.ordinal0()) / 7 + 1, 2),
            "W" => (i64::from(date.day0()) / 7 + 1, 1),
            "IW" => (i64::from(iso.week()), 2),
            "IDDD" => (i64::from(iso.week() - 1) * 7 + weekday, 3),
            "ID" => (weekday, 1),
            "DDD" => (i64::from(date.ordinal()), 3),
            "DD" => (i64::from(date.day()), 2),
            "D" => (i64::from(date.weekday().number_from_sunday()), 1),
            "J" => (self.julian, 1),
            "HH" | "HH12" => ((hour + 11) % 12 + 1, 2),
            "HH24" => (hour, 2),
            "MI" => (self.seconds / 60 % 60, 2),
            "SS" => (self.seconds % 60, 2),
            "SSSS" | "SSSSS" => (self.seconds, 1),
            _ => return None,
        })
    }

    fn text(&self, word: &str, raw: &str, prefix: Option<&str>) -> String {
        let hour = self.seconds / 3600;
        let (mut text, width) = match word {
            "DAY" => (self.date.format("%A").to_string(), 9),
            "DY" => (self.date.format("%a").to_string(), 3),
            "MONTH" => (self.date.format("%B").to_string(), 9),
            "MON" => (self.date.format("%b").to_string(), 3),
            "RM" => (roman(self.date.month0() as usize).to_owned(), 4),
            "AD" | "BC" => (if self.year() > 0 { "AD" } else { "BC" }.into(), 0),
            "A.D." | "B.C." => (if self.year() > 0 { "A.D." } else { "B.C." }.into(), 0),
            "AM" | "PM" => (if hour < 12 { "AM" } else { "PM" }.into(), 0),
            "A.M." | "P.M." => (if hour < 12 { "A.M." } else { "P.M." }.into(), 0),
            "TZ" => (self.abbreviation.clone(), 0),
            "OF" | "TZH" | "TZM" => {
                return self.offset_field(word, matches!(prefix, Some("FM" | "fm")));
            }
            "FX" => return String::new(),
            _ => return raw.to_owned(),
        };
        if raw.bytes().next().is_some_and(|c| c.is_ascii_lowercase()) {
            text.make_ascii_lowercase();
        } else if raw == word {
            text.make_ascii_uppercase();
        }
        if prefix.is_some() { text } else { format!("{text:<width$}") }
    }

    fn offset_field(&self, word: &str, fill: bool) -> String {
        let sign = if self.offset < 0 { '-' } else { '+' };
        let seconds = self.offset.unsigned_abs();
        let hours = seconds / 3600;
        let minutes = seconds / 60 % 60;
        let width = if fill && word == "OF" { 0 } else { 2 };
        match word {
            "TZM" => format!("{minutes:02}"),
            "OF" if !seconds.is_multiple_of(3600) => format!("{sign}{hours:0width$}:{minutes:02}"),
            _ => format!("{sign}{hours:0width$}"),
        }
    }
}

/// Format an interval without inventing a calendar date. Hours can exceed
/// 23, and the month, day and clock parts keep their independent signs.
///
/// # Errors
/// Calendar names, weekday fields and zone offsets require an instant.
pub fn to_char_interval(value: Interval, pattern: &str) -> Result<String, TemporalError> {
    if !value.is_finite() {
        return Err(TemporalError::TimestampOverflow);
    }
    render(pattern, |field| interval_field(value, field))
}

fn interval_field(value: Interval, field: &Field<'_>) -> Result<String, TemporalError> {
    let months = i64::from(value.months);
    let (year, month) = (months / 12, months % 12);
    let days = i64::from(value.days);
    let seconds = value.micros / SECOND;
    let hours = seconds / 3600;
    if let Some(fraction) = field.fraction(value.micros % SECOND) {
        return Ok(fraction);
    }
    let (n, width) = match field.word {
        "RM" => return Ok(roman_span(value.months, field.raw, field.prefix)),
        "Y,YYY" => return Ok(field.grouped(year)),
        "YYYY" | "YYY" | "YY" | "Y" => year_digits(year, field.word.len()),
        "CC" => (year / 100, 2),
        "Q" if month == 0 => return Ok(String::new()),
        "Q" => ((month - 1) / 3 + 1, 1),
        "MM" => (month, 2),
        "DD" => (days, 2),
        "DDD" => (months * 30 + days, 3),
        "WW" => ((months * 30 + days - 1) / 7 + 1, 2),
        "W" => ((days - 1) / 7 + 1, 1),
        "HH" | "HH12" => (if hours % 12 == 0 { 12 } else { hours % 12 }, 2),
        "HH24" => (hours, 2),
        "MI" => (seconds / 60 % 60, 2),
        "SS" => (seconds % 60, 2),
        "SSSS" | "SSSSS" => (seconds, 1),
        "AM" | "PM" | "A.M." | "P.M." => {
            let label = match (hours % 24 >= 12, field.word.contains('.')) {
                (false, false) => "AM",
                (true, false) => "PM",
                (false, true) => "A.M.",
                (true, true) => "P.M.",
            };
            return Ok(if field.raw == field.word {
                label.to_owned()
            } else {
                label.to_ascii_lowercase()
            });
        }
        "FX" => return Ok(String::new()),
        _ => return Err(TemporalError::IntervalFormat),
    };
    Ok(field.decimal(n, width + usize::from(n < 0 && width > 1)))
}

/// Positive spans count from January; negative spans count back from December.
fn roman_span(months: i32, raw: &str, prefix: Option<&str>) -> String {
    if months == 0 {
        return String::new();
    }
    let index = if months > 0 { (months - 1) % 12 } else { months.rem_euclid(12) };
    let label = roman(index.unsigned_abs() as usize);
    let width = if prefix.is_some() { 0 } else { 4 };
    let mut text = format!("{label:<width$}");
    if raw == "rm" {
        text.make_ascii_lowercase();
    }
    text
}

fn roman(index: usize) -> &'static str {
    ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"][index]
}

fn fraction_digits(word: &str) -> Option<u32> {
    match word {
        "MS" => Some(3),
        "US" => Some(6),
        _ => word.strip_prefix("FF")?.parse().ok(),
    }
}

/// SQL year numbering has no zero. Year 0 in the astronomical calendar is 1 BC.
fn historical(year: i64) -> i64 {
    if year > 0 { year } else { 1 - year }
}

fn year_digits(year: i64, width: usize) -> (i64, usize) {
    let value = match width {
        1 => year % 10,
        2 => year % 100,
        3 => year % 1000,
        _ => year,
    };
    (value, width)
}

fn ordinal(value: i64, suffix: Option<&str>) -> &'static str {
    let n = value.unsigned_abs();
    let suffixes = match suffix {
        Some("th") => ["th", "st", "nd", "rd"],
        Some("TH") => ["TH", "ST", "ND", "RD"],
        _ => return "",
    };
    match (n % 100, n % 10) {
        (11..=13, _) => suffixes[0],
        (_, 1) => suffixes[1],
        (_, 2) => suffixes[2],
        (_, 3) => suffixes[3],
        _ => suffixes[0],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::parse_timestamp;

    #[test]
    fn invariant_interval_format_preserves_component_signs() -> Result<(), TemporalError> {
        let span = Interval { months: -15, days: -14, micros: -136_923_012_345 };
        assert_eq!(
            to_char_interval(span, "YYYY-MM-DD HH24:MI:SS.MS US FF6 RM")?,
            "-0001--03--14 -38:-02:-03.-12 -12345 -12345 X   "
        );
        for (months, result) in
            [(-13, "XII"), (-12, "I"), (-1, "XII"), (0, ""), (1, "I"), (12, "XII"), (13, "I")]
        {
            let interval = Interval { months, ..Interval::default() };
            assert_eq!(to_char_interval(interval, "FMRM")?, result);
        }
        assert_eq!(to_char_interval(span, "DAY"), Err(TemporalError::IntervalFormat));
        Ok(())
    }

    #[test]
    fn invariant_iso_dates_use_their_own_year() -> Result<(), TemporalError> {
        let instant = parse_timestamp("2000-01-01 00:00:07.123456", 6, 0)?;
        let format = "IYYY-IW-ID IDDD YYYYTH Y,YYY FMDDth FMDAY FMRM CC J HH:MI:SS p.m. FF1 FF4 US";
        let expected =
            "1999-52-6 363 2000TH 2,000 1st SATURDAY I 20 2451545 12:00:07 a.m. 1 1234 123456";
        assert_eq!(to_char(instant, None, format)?, expected);
        let ancient = parse_timestamp("0097-02-16 BC", 6, 0)?;
        let format = "YYYY AD CC FMYYYYth IYYY MM Dayth Month RM";
        assert_eq!(
            to_char(ancient, None, format)?,
            "0097 BC -01 97th 0097 02 Tuesday   February  II  "
        );
        Ok(())
    }

    #[test]
    fn invariant_offset_and_date_describe_one_local_instant() -> Result<(), TemporalError> {
        let format = "YYYY-MM-DD HH24:MI:SS.MS YYYYth SSSSS AD";
        assert_eq!(to_char(-1, None, format)?, "1969-12-31 23:59:59.999 1969th 86399 AD");
        let zone = Some("America/Los_Angeles");
        let format = "YYYY-MM-DD HH24:MI TZ tz OF TZH:TZM";
        assert_eq!(to_char(0, zone, format)?, "1969-12-31 16:00 PST pst -08 -08:00");
        assert_eq!(to_char(0, Some("Asia/Kolkata"), "HH24:MI of tzh:tzm")?, "05:30 +05:30 +05:30");
        Ok(())
    }

    #[test]
    fn invariant_quoted_text_preserves_literals() -> Result<(), TemporalError> {
        let format = r#""HH:MI:SS is" HH:MI:SS "\"text between quote marks\"""#;
        assert_eq!(to_char(0, None, format)?, "HH:MI:SS is 12:00:00 \"text between quote marks\"");
        let format = "DY Dy dy DAY Day day RM FMRM TH YYYYth DDth FMDDTH";
        let stamp = parse_timestamp("2004-09-13 12:00:00", 6, 0)?;
        assert_eq!(
            to_char(stamp, None, format)?,
            "MON Mon mon MONDAY    Monday    monday    IX   IX TH 2004th 13th 13TH"
        );
        Ok(())
    }
}
