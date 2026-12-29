//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Date/time field names are shared by EXTRACT and `date_part`.

use super::TemporalError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Unit {
    Epoch,
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Decade,
    Century,
    Millennium,
    DayOfWeek,
    DayOfYear,
    IsoDayOfWeek,
    IsoYear,
    Julian,
    TimeZone,
    TimeZoneHour,
    TimeZoneMinute,
}

impl Unit {
    pub(crate) fn parse(name: &str, ty: &'static str) -> Result<Self, TemporalError> {
        // Postgres's interval unit dictionary is consulted before its
        // dictionary of special date fields (datetime.c, DecodeUnits).
        Ok(match name.to_ascii_lowercase().as_str() {
            "epoch" => Self::Epoch,
            "us" | "usec" | "usecs" | "usecond" | "useconds" | "microsecond" | "microseconds" => {
                Self::Microsecond
            }
            "ms" | "msec" | "msecs" | "msecond" | "mseconds" | "millisecond" | "milliseconds" => {
                Self::Millisecond
            }
            "s" | "sec" | "secs" | "second" | "seconds" => Self::Second,
            "m" | "min" | "mins" | "minute" | "minutes" => Self::Minute,
            "h" | "hr" | "hrs" | "hour" | "hours" => Self::Hour,
            "d" | "day" | "days" => Self::Day,
            "w" | "week" | "weeks" => Self::Week,
            "mon" | "mons" | "month" | "months" => Self::Month,
            "qtr" | "quarter" => Self::Quarter,
            "y" | "yr" | "yrs" | "year" | "years" => Self::Year,
            "dec" | "decs" | "decade" | "decades" => Self::Decade,
            "c" | "cent" | "century" | "centuries" => Self::Century,
            "mil" | "mils" | "millennium" | "millenniums" | "millennia" => Self::Millennium,
            "dow" => Self::DayOfWeek,
            "doy" => Self::DayOfYear,
            "isodow" => Self::IsoDayOfWeek,
            "isoyear" => Self::IsoYear,
            "j" | "jd" | "julian" => Self::Julian,
            "timezone" => Self::TimeZone,
            "timezone_h" | "timezone_hour" => Self::TimeZoneHour,
            "timezone_m" | "timezone_minute" => Self::TimeZoneMinute,
            unit => return Err(TemporalError::Unknown { unit: unit.to_owned(), ty }),
        })
    }
}
