//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A zoned time retains a numeric displacement, not a geographic zone.
//! Its UTC clock can cross midnight. Only changing the display zone wraps it.

use super::timestamp::{DAY, SECOND, iso_zone};
use super::{
    TemporalError as Error, epoch, finite_timestamp, format_time, local_timestamp, round_time,
    time, zone,
};
use bigdecimal::BigDecimal;
use std::fmt;

/// PostgreSQL TIME WITH TIME ZONE. The clock includes the 24:00 endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZonedTime {
    clock: i64,
    east: i32,
}

impl ZonedTime {
    /// Resolve any input region against the supplied date, or the session's
    /// current day when no explicit time zone was given.
    pub fn parse(input: &str, precision: u8, session: &str, now: i64) -> Result<Self, Error> {
        let invalid = |error| match error {
            Error::Invalid { .. } => {
                Error::Invalid { ty: "time with time zone", input: input.into() }
            }
            other => other,
        };
        let (clock, date, name) = time::parse_clock(input, 6).map_err(invalid)?;
        let civil = match date {
            Some(day) => super::combine_date_time(day, clock)?,
            None => today_at(now, session, clock)?,
        };
        let east = zone::resolve(name, civil, session, input).map_err(invalid)?;
        Self { clock, east }.round(precision)
    }

    /// Attach the offset in effect on the current session date.
    pub fn in_session(clock: i64, session: &str, now: i64) -> Result<Self, Error> {
        let clock = round_time(clock, 6)?;
        let east = zone::resolve("", today_at(now, session, clock)?, session, session)?;
        Ok(Self { clock, east })
    }

    /// Project an instant using its own date's zone rules.
    pub fn from_timestamp(utc: i64, name: &str) -> Result<Self, Error> {
        if !finite_timestamp(utc) {
            return Err(Error::TimestampOverflow);
        }
        let (east, _) = zone::observed(name, utc)?;
        let (_, clock) = epoch::split(utc);
        Self { clock, east: 0 }.at_offset(i64::from(east))
    }

    /// The wall clock component, as returned by a cast to TIME.
    pub fn clock(self) -> i64 {
        self.clock
    }

    /// Replace the wall clock after interval arithmetic, retaining the offset.
    pub fn with_clock(self, clock: i64) -> Result<Self, Error> {
        Ok(Self { clock: round_time(clock, 6)?, ..self })
    }

    /// Apply a precision modifier without changing the displacement.
    pub fn round(self, precision: u8) -> Result<Self, Error> {
        Ok(Self { clock: round_time(self.clock, precision)?, ..self })
    }

    fn utc(self) -> i64 {
        self.clock - i64::from(self.east) * SECOND
    }

    /// Combine the displacement and wall clock before checking the timestamp range.
    pub fn at_date(self, days: i64) -> Result<i64, Error> {
        super::combine_date_time(days, self.utc())
    }

    /// A named output zone uses its current displacement, since TIME retains no date.
    pub fn at_zone(self, name: &str, now: i64) -> Result<Self, Error> {
        let (east, _) = zone::observed(name, now)?;
        self.at_offset(i64::from(east))
    }

    /// Express this clock at another offset, normalizing across midnight.
    pub fn at_offset(self, seconds: i64) -> Result<Self, Error> {
        let east = i32::try_from(seconds)
            .ok()
            .filter(|v| *v != i32::MIN)
            .ok_or_else(|| Error::NumericZoneRange(seconds.to_string()))?;
        Ok(Self { clock: (self.utc() + seconds * SECOND).rem_euclid(DAY), east })
    }

    /// The exact decimal projection for EXTRACT.
    pub fn extract(self, name: &str) -> Result<String, Error> {
        let (value, scale) = time::part(name, self.clock, Some(self.east))?;
        Ok(BigDecimal::new(value.into(), scale).to_plain_string())
    }

    /// Floating point projection for `date_part`.
    pub fn date_part(self, name: &str) -> Result<f64, Error> {
        time::date_part(name, self.clock, Some(self.east))
    }

    /// Match PostgreSQL's comparison tuple, UTC microseconds followed by
    /// seconds west. Biased big-endian components sort in ordinary byte order.
    pub fn encode(self) -> Vec<u8> {
        let mut key = Vec::with_capacity(12);
        key.extend_from_slice(&(self.utc() ^ i64::MIN).to_be_bytes());
        key.extend_from_slice(&(-self.east ^ i32::MIN).to_be_bytes());
        key
    }

    /// Restore a storage key. Reject malformed data before clock arithmetic.
    pub fn decode(key: &[u8]) -> Result<Self, Error> {
        let (time, offset) = components(key)?;
        let east = (offset ^ i32::MIN).checked_neg().ok_or(Error::InvalidZonedTime)?;
        let clock = (time ^ i64::MIN)
            .checked_add(i64::from(east) * SECOND)
            .filter(|v| (0..=DAY).contains(v))
            .ok_or(Error::InvalidZonedTime)?;
        Ok(Self { clock, east })
    }

    /// PostgreSQL sends local microseconds and signed seconds west of UTC.
    pub fn to_wire(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(12);
        bytes.extend_from_slice(&self.clock.to_be_bytes());
        bytes.extend_from_slice(&(-self.east).to_be_bytes());
        bytes
    }

    /// Validate the binary protocol's time and offset fields independently.
    pub fn from_wire(bytes: &[u8], precision: u8) -> Result<Self, Error> {
        let (clock, west) = components(bytes)?;
        if !(0..=DAY).contains(&clock) || west.unsigned_abs() >= 16 * 3600 {
            return Err(Error::InvalidZonedTime);
        }
        Self { clock, east: -west }.round(precision)
    }
}

fn today_at(now: i64, session: &str, clock: i64) -> Result<i64, Error> {
    if !finite_timestamp(now) {
        return Err(Error::TimestampOverflow);
    }
    let local = epoch::timestamp_key(local_timestamp(now, session)?);
    let day = i128::from(DAY);
    epoch::wall(local.div_euclid(day) * day + i128::from(clock))
}

fn components(bytes: &[u8]) -> Result<(i64, i32), Error> {
    let (time, offset) = bytes.split_first_chunk().ok_or(Error::InvalidZonedTime)?;
    let offset = offset.try_into().map_err(|_| Error::InvalidZonedTime)?;
    Ok((i64::from_be_bytes(*time), i32::from_be_bytes(offset)))
}

impl fmt::Display for ZonedTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", format_time(self.clock), iso_zone(self.east))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offset_is_retained_and_breaks_utc_ties() -> Result<(), Error> {
        let parse = |s| ZonedTime::parse(s, 6, "UTC", 0);
        let before = parse("12:00+01")?;
        let after = parse("11:00+00")?;
        assert!(before.encode() < after.encode());
        assert_eq!(before.extract("epoch")?, after.extract("epoch")?);
        for value in [before, after, parse("00:00+15:59:59")?, parse("24:00-07")?] {
            assert_eq!(ZonedTime::decode(&value.encode())?, value);
            assert_eq!(ZonedTime::from_wire(&value.to_wire(), 6)?, value);
        }
        assert!(ZonedTime::decode(&[0xff; 12]).is_err());
        assert!(ZonedTime::from_wire(&[0; 13], 6).is_err());
        assert_eq!(before.at_zone("UTC+10", 0)?.to_string(), "01:00:00-10");
        Ok(())
    }

    #[test]
    fn date_selects_summer_or_winter_offset() -> Result<(), Error> {
        let winter = ZonedTime::parse("2003-03-07 15:36:39 America/New_York", 2, "UTC", 0)?;
        let summer = ZonedTime::parse("2003-07-07 15:36:39 America/New_York", 2, "UTC", 0)?;
        assert_eq!(winter.to_string(), "15:36:39-05");
        assert_eq!(summer.to_string(), "15:36:39-04");
        assert!(ZonedTime::parse("15:36:39 America/New_York", 2, "UTC", 0).is_err());
        Ok(())
    }
}
