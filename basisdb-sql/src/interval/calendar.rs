//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Calendar arithmetic applies months before days and days before elapsed
//! microseconds. The zone offset is redetermined after each calendar step.

use super::{DAY, Interval, IntervalError as Error, IntervalStyle, SECOND};
use crate::temporal::{
    date, date_to_timestamp, epoch, finite_timestamp, local_timestamp, timestamp_key, utc_timestamp,
};
use chrono::Datelike;

fn local(ts: i64, zone: Option<&str>) -> Result<i64, Error> {
    Ok(match zone {
        Some(name) => local_timestamp(ts, name)?,
        None => ts,
    })
}

fn year_month(day: i64) -> Result<(i32, u32, u32), Error> {
    let (civil, offset) = date::fields(day);
    let year = i32::try_from(i64::from(civil.year()) + offset).map_err(|_| Error::Timestamp)?;
    Ok((year, civil.month(), civil.day()))
}

fn month_length(year: i32, month: u32) -> Result<i64, Error> {
    let start = date::civil_days(year, month, 1).ok_or(Error::Timestamp)?;
    let (y, m) = if month == 12 { (year + 1, 1) } else { (year, month + 1) };
    Ok(date::civil_days(y, m, 1).ok_or(Error::Timestamp)? - start)
}

fn shift_months(day: i64, delta: i32) -> Result<i64, Error> {
    let (year, month, d) = year_month(day)?;
    let sum = i64::from(year) * 12 + i64::from(month - 1) + i64::from(delta);
    let year = i32::try_from(sum.div_euclid(12)).map_err(|_| Error::Timestamp)?;
    let month = u32::try_from(sum.rem_euclid(12) + 1).map_err(|_| Error::Timestamp)?;
    let max = u32::try_from(month_length(year, month)?).map_err(|_| Error::Timestamp)?;
    date::civil_days(year, month, d.min(max)).ok_or(Error::Timestamp)
}

/// Add an interval in either a civil calendar or a named zone.
pub fn add_to_timestamp(
    mut micros: i64,
    delta: Interval,
    zone: Option<&str>,
) -> Result<i64, Error> {
    if !delta.is_finite() {
        if !finite_timestamp(micros) && micros != delta.micros {
            return Err(Error::Timestamp);
        }
        return Ok(delta.micros);
    }
    if !finite_timestamp(micros) {
        return Ok(micros);
    }
    for months in [true, false] {
        let step = if months { delta.months } else { delta.days };
        if step == 0 {
            continue;
        }
        let wall = local(micros, zone)?;
        let (days, clock) = epoch::split(wall);
        let moved = if months { shift_months(days, step)? } else { days + i64::from(step) };
        let civil = epoch::wall(timestamp_key(date_to_timestamp(moved)?) + i128::from(clock))?;
        micros = match zone {
            Some(z) => utc_timestamp(civil, z)?,
            None => civil,
        };
    }
    Ok(epoch::encode(timestamp_key(micros) + i128::from(delta.micros))?)
}

/// Difference in elapsed time, retaining days independent of time-of-day.
pub fn difference(a: i64, b: i64) -> Result<Interval, Error> {
    if !finite_timestamp(a) || !finite_timestamp(b) {
        if a == b {
            return Err(Error::Overflow);
        }
        return Ok(if a < b { Interval::NEG_INFINITY } else { Interval::INFINITY });
    }
    let micros = i64::try_from(timestamp_key(a) - timestamp_key(b)).map_err(|_| Error::Overflow)?;
    Interval { micros, ..Interval::default() }.justify_hours()
}

/// Symbolic field difference. Borrowing days uses the earlier date's month.
pub fn age(a: i64, b: i64, zone: Option<&str>) -> Result<Interval, Error> {
    if !finite_timestamp(a) || !finite_timestamp(b) {
        return difference(a, b);
    }
    let negative = timestamp_key(a) < timestamp_key(b);
    let (late, early) = if negative { (b, a) } else { (a, b) };
    let (late_day, late_time) = epoch::split(local(late, zone)?);
    let (early_day, early_time) = epoch::split(local(early, zone)?);
    let (year, month, day) = year_month(late_day)?;
    let (py, pm, pd) = year_month(early_day)?;
    let mut months = i64::from(year - py) * 12 + i64::from(month) - i64::from(pm);
    let mut days = i64::from(day) - i64::from(pd);
    let mut micros = late_time - early_time;
    if micros < 0 {
        micros += DAY;
        days -= 1;
    }
    if days < 0 {
        days += month_length(py, pm)?;
        months -= 1;
    }
    let value = Interval {
        months: i32::try_from(months).map_err(|_| Error::Overflow)?,
        days: i32::try_from(days).map_err(|_| Error::Overflow)?,
        micros,
    };
    if negative { value.neg() } else { Ok(value) }
}

/// Return the beginning of the fixed-width bin containing the instant.
pub fn date_bin(stride: Interval, source: i64, origin: i64) -> Result<i64, Error> {
    if !finite_timestamp(source) {
        return Ok(source);
    }
    if !finite_timestamp(origin) {
        return Err(Error::Origin);
    }
    if !stride.is_finite() {
        return Err(Error::InfiniteStride);
    }
    if stride.months != 0 {
        return Err(Error::CalendarStride);
    }
    let step = i64::from(stride.days)
        .checked_mul(DAY)
        .and_then(|d| d.checked_add(stride.micros))
        .ok_or(Error::Overflow)?;
    if step <= 0 {
        return Err(Error::InvalidParameter("stride must be greater than zero"));
    }
    let delta = i64::try_from(timestamp_key(source) - timestamp_key(origin))
        .map_err(|_| Error::Overflow)?;
    Ok(epoch::encode(timestamp_key(source) - i128::from(delta.rem_euclid(step)))?)
}

impl Interval {
    /// A zone displacement has no calendar components. PostgreSQL takes the
    /// whole seconds of an interval, truncating subsecond offsets toward zero.
    pub fn zone_seconds(self, style: IntervalStyle) -> Result<i64, Error> {
        if !self.is_finite() {
            return Err(Error::InfiniteZone(self.format(style)));
        }
        if self.months != 0 || self.days != 0 {
            return Err(Error::CalendarZone(self.format(style)));
        }
        Ok(self.micros / SECOND)
    }

    /// AT TIME ZONE with an interval. A zoned source projects onto its
    /// local clock. A civil source is interpreted at that offset from UTC.
    pub fn timezone(
        self,
        timestamp: i64,
        zoned_source: bool,
        style: IntervalStyle,
    ) -> Result<i64, Error> {
        if !finite_timestamp(timestamp) {
            return Ok(timestamp);
        }
        let offset = i128::from(self.zone_seconds(style)?) * i128::from(SECOND);
        let utc = timestamp_key(timestamp);
        Ok(epoch::encode(if zoned_source { utc + offset } else { utc - offset })?)
    }

    /// Cast to TIME by dropping all whole calendar and elapsed days.
    pub fn to_time(self) -> Result<i64, Error> {
        if !self.is_finite() {
            return Err(Error::InfiniteTimeCast);
        }
        Ok(self.micros.rem_euclid(DAY))
    }

    /// Apply the elapsed part to a wall clock and wrap at midnight.
    pub fn add_to_time(self, clock: i64) -> Result<i64, Error> {
        if !self.is_finite() {
            return Err(Error::InfiniteTimeAdd);
        }
        Ok((clock.rem_euclid(DAY) + self.micros % DAY).rem_euclid(DAY))
    }

    /// Subtract without negating a potentially minimum-width component.
    pub fn subtract_from_time(self, clock: i64) -> Result<i64, Error> {
        if !self.is_finite() {
            return Err(Error::InfiniteTimeSubtract);
        }
        Ok((clock.rem_euclid(DAY) - self.micros % DAY).rem_euclid(DAY))
    }
}
