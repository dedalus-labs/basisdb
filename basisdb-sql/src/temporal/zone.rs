//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! TIME validates a supplied offset without shifting the wall clock.

use super::{TemporalError, abbreviations};
use jiff::{
    Timestamp,
    tz::{AmbiguousOffset, Offset, TimeZone},
};

pub(super) fn validate(zone: &str, dated: bool, input: &str) -> Result<(), TemporalError> {
    let name = zone.to_ascii_uppercase();
    if zone.is_empty()
        || abbreviations::fixed(&name).is_some()
        || abbreviations::region(&name).is_some()
    {
        return Ok(());
    }
    if displacement(zone, input)?.is_some() {
        return Ok(());
    }
    if !zone.contains('/') {
        return Err(invalid(input));
    }
    let tz = TimeZone::get(zone).map_err(|_| TemporalError::TimeZone(zone.to_ascii_lowercase()))?;
    // An abbreviation gives the offset directly. A region with a transition
    // history requires a date, even though TIME discards the offset.
    if !dated && tz.following(Timestamp::MIN).next().is_some() {
        return Err(invalid(input));
    }
    Ok(())
}

fn offset(raw: &str, input: &str) -> Result<i32, TemporalError> {
    let digits = |s: &str| {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid(input));
        }
        s.parse::<u32>().map_err(|_| TemporalError::Displacement(input.into()))
    };
    let (hours, minutes, seconds) = if let Some((hours, rest)) = raw.split_once(':') {
        let (minutes, seconds) = rest.split_once(':').unwrap_or((rest, "0"));
        let tail = |field: &str| if field.is_empty() { Ok(0) } else { digits(field) };
        (digits(hours)?, tail(minutes)?, tail(seconds)?)
    } else if raw.len() > 2 {
        let value = digits(raw)?;
        (value / 100, value % 100, 0)
    } else {
        (digits(raw)?, 0, 0)
    };
    if hours > 15 || minutes > 59 || seconds > 59 {
        return Err(TemporalError::Displacement(input.into()));
    }
    i32::try_from(hours * 3600 + minutes * 60 + seconds)
        .map_err(|_| TemporalError::Displacement(input.into()))
}

pub(super) fn invalid(input: &str) -> TemporalError {
    TemporalError::Invalid { ty: "time", input: input.to_owned() }
}

/// Far-future IANA offsets are generated from a repeating POSIX rule. When
/// the year exceeds jiff's range, project it into the 9200..9600 cycle.
fn instant(micros: i64) -> Result<Timestamp, TemporalError> {
    const YEAR_9200: i128 = 228_156_739_200_000_000;
    const CYCLE: i128 = 146_097 * 86_400_000_000;
    let micros = super::timestamp_key(micros);
    let value = if micros >= YEAR_9200 { YEAR_9200 + (micros - YEAR_9200) % CYCLE } else { micros };
    let value = i64::try_from(value).map_err(|_| TemporalError::TimestampOverflow)?;
    Timestamp::from_microsecond(value).map_err(|_| TemporalError::TimestampOverflow)
}

/// A numeric displacement follows ISO, while the sign of a POSIX zone
/// expresses the number of hours west of UTC.
fn displacement(name: &str, input: &str) -> Result<Option<i32>, TemporalError> {
    if let Some(raw) = name.strip_prefix(['-', '+']) {
        let value = offset(raw, input)?;
        return Ok(Some(if name.starts_with('-') { -value } else { value }));
    }
    if let Some(pos) = name.find(['-', '+'])
        && name[..pos].bytes().all(|b| b.is_ascii_alphabetic())
        && pos >= 3
    {
        let value = offset(&name[pos + 1..], input)?;
        return Ok(Some(if name[pos..].starts_with('-') { value } else { -value }));
    }
    Ok(None)
}

/// Postgres prefers the pre-transition offset in a gap, and the
/// post-transition offset in a fold (`DetermineTimeZoneOffsetInternal`).
fn local_offset(zone: &TimeZone, local: Timestamp) -> i32 {
    let wall = TimeZone::UTC.to_datetime(local);
    let offset = match zone.to_ambiguous_timestamp(wall).offset() {
        AmbiguousOffset::Unambiguous { offset } => offset,
        AmbiguousOffset::Gap { before, .. } => before,
        AmbiguousOffset::Fold { after, .. } => after,
    };
    offset.seconds()
}

/// Resolve an explicit zone or the session zone at a civil timestamp.
pub(super) fn resolve(
    name: &str,
    local: i64,
    session: &str,
    input: &str,
) -> Result<i32, TemporalError> {
    let local = instant(local)?;
    if name.is_empty() {
        return Ok(local_offset(&load(session)?, local));
    }
    if let Some(seconds) = displacement(name, input)? {
        return Ok(seconds);
    }
    if name.contains('/') || posix_name(name) {
        return Ok(local_offset(&load(name)?, local));
    }
    // A historical abbreviation in the active zone takes precedence
    // over the global abbreviation table, including local mean time.
    let active = load(session)?;
    let info = active.to_offset_info(local);
    if info.abbreviation().eq_ignore_ascii_case(name) {
        return Ok(info.offset().seconds());
    }
    let first = active.to_offset_info(Timestamp::MIN);
    if first.abbreviation().eq_ignore_ascii_case(name) {
        return Ok(first.offset().seconds());
    }
    let upper = name.to_ascii_uppercase();
    if let Some(seconds) = abbreviations::fixed(&upper) {
        return Ok(seconds);
    }
    if let Some(region) = abbreviations::region(&upper) {
        let zone = load(region)?;
        let original = local_offset(&zone, local);
        let instant =
            Timestamp::from_microsecond(local.as_microsecond() - i64::from(original) * 1_000_000)
                .map_err(|_| TemporalError::TimestampOverflow)?;
        let info = zone.to_offset_info(instant);
        // A dynamic abbreviation selects its own interpretation at a
        // transition, even for a wall time inside a gap.
        return Ok(if info.abbreviation().eq_ignore_ascii_case(name) {
            info.offset().seconds()
        } else {
            original
        });
    }
    Err(invalid(input))
}

fn posix_name(name: &str) -> bool {
    !name.contains('/')
        && name.starts_with(|c: char| c.is_ascii_alphabetic())
        && name.bytes().any(|b| b.is_ascii_digit())
}

fn load(name: &str) -> Result<TimeZone, TemporalError> {
    // SET TimeZone parses HH:MM as a POSIX zone (positive west), but a
    // numeric displacement in a timestamp literal uses ISO (positive east).
    let raw = name.strip_prefix(['+', '-']).unwrap_or(name);
    if raw.starts_with(|c: char| c.is_ascii_digit()) {
        let seconds = offset(raw, name)?;
        let negative = raw.contains(':') != name.starts_with('-');
        let span = Offset::from_seconds(if negative { -seconds } else { seconds })
            .map_err(|_| TemporalError::Displacement(name.to_owned()))?;
        return Ok(TimeZone::fixed(span));
    }
    let unknown = |_| TemporalError::TimeZone(name.to_owned());
    if posix_name(name) {
        // POSIX leaves an omitted daylight rule to the host. Postgres's
        // tzcode supplies the modern US rule in this case.
        let needs_rule = !name.contains(',') && name.ends_with(|c: char| c.is_ascii_alphabetic());
        return if needs_rule {
            TimeZone::posix(&format!("{name},M3.2.0,M11.1.0")).map_err(unknown)
        } else {
            TimeZone::posix(name).map_err(unknown)
        };
    }
    let upper = name.to_ascii_uppercase();
    let region = abbreviations::region(&upper).unwrap_or(name);
    TimeZone::get(region).map_err(unknown)
}

/// Return the offset and display abbreviation observed at a UTC instant.
pub(super) fn observed(name: &str, utc: i64) -> Result<(i32, String), TemporalError> {
    let upper = name.to_ascii_uppercase();
    if let Some(seconds) = abbreviations::fixed(&upper) {
        return Ok((seconds, upper));
    }
    let zone = load(name)?;
    let info = zone.to_offset_info(instant(utc)?);
    Ok((info.offset().seconds(), info.abbreviation().to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_zones_and_iso_displacements_use_opposite_signs() -> Result<(), TemporalError> {
        for (name, seconds) in
            [("00:30", -1800), ("+02:00", -7200), ("-00:30", 1800), ("-13:00", 46800)]
        {
            assert_eq!(observed(name, 0)?.0, seconds);
            assert_eq!(resolve("", 0, name, "")?, seconds);
        }
        assert_eq!(resolve("+02:00", 0, "UTC", "")?, 7200);
        assert_eq!(resolve("-00:30", 0, "UTC", "")?, -1800);
        Ok(())
    }
}

#[cfg(test)]
mod projection_tests {
    use super::*;
    use crate::temporal::{
        date_trunc, format_timestamp, format_timestamptz, local_timestamp, parse_timestamp,
        parse_timestamptz, utc_timestamp,
    };

    #[test]
    fn named_and_posix_zones_resolve_at_the_requested_instant() -> Result<(), TemporalError> {
        let winter = parse_timestamp("2014-12-10 10:10:10", 6, 0)?;
        for zone in ["FOO8BAR", "PST8PDT,M3.2.0,M11.1.0"] {
            assert_eq!(format_timestamptz(utc_timestamp(winter, zone)?), "2014-12-10 18:10:10+00");
        }
        let daylight = parse_timestamptz("2011-03-26 23:00:00 UTC", 6, 0)?;
        assert_eq!(format_timestamp(local_timestamp(daylight, "MSK")?), "2011-03-27 03:00:00");
        let winter = parse_timestamptz("2001-02-16 20:38:40+00", 6, 0)?;
        assert_eq!(
            format_timestamptz(date_trunc("day", winter, Some("VET"))?),
            "2001-02-16 04:00:00+00"
        );
        Ok(())
    }

    #[test]
    fn timestamp_offsets_have_a_separate_lexical_boundary() -> Result<(), TemporalError> {
        assert_eq!(
            format_timestamptz(parse_timestamptz("2001-01-01+11", 6, 0)?),
            "2000-12-31 13:00:00+00"
        );
        for zone in ["+1", "+1:", "+1:0", "+100", "+01:00"] {
            assert_eq!(utc_timestamp(0, zone)?, -3_600_000_000);
        }
        assert_eq!(utc_timestamp(0, "+10:00:01")?, -36_001_000_000);
        assert_eq!(utc_timestamp(0, "2"), Err(TemporalError::NumericZone("2".into())));
        assert_eq!(utc_timestamp(0, "+16"), Err(TemporalError::NumericZoneRange("+16".into())));
        assert_eq!(
            utc_timestamp(0, "No/Such_Region"),
            Err(TemporalError::TimeZone("No/Such_Region".into()))
        );
        assert_eq!(
            parse_timestamptz("2001-01-01 00:00 No/Such_Region", 6, 0),
            Err(TemporalError::TimeZone("no/such_region".into()))
        );
        Ok(())
    }
}
