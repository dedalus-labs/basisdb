//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Postgres civil date and time input, display and field extraction.

mod abbreviations;
pub(crate) mod date;
mod date_input;
pub(crate) mod epoch;
mod format;
pub use format::{to_char, to_char_interval};
mod series;
mod time;
mod timestamp;
mod timestamp_fields;
pub(crate) mod unit;
mod zone;
mod zoned_time;
pub use zoned_time::ZonedTime;

pub use date::{
    DateOrder, DateStyle, date_from_micros, extract_date, finite_date, format_date,
    format_date_with, make_date, parse_date, parse_date_with,
};
pub use epoch::{
    extended_timestamp, timestamp_from_wire, timestamp_key, timestamp_to_wire, to_timestamp,
};
pub use series::{generate_series, integer_series};
pub use time::{date_part_time, extract_time, format_time, make_time, parse_time, round_time};
pub use timestamp::{
    finite_timestamp, format_timestamp, format_timestamp_with, format_timestamptz, local_timestamp,
    parse_timestamp, parse_timestamp_with, parse_timestamptz, round_timestamp, utc_timestamp,
};
pub use timestamp_fields::{
    combine_date_time, date_part_date, date_part_timestamp, date_to_timestamp, date_trunc,
    date_trunc_date, extract_timestamp,
};

/// Postgres distinguishes malformed input, impossible fields, and invalid units.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TemporalError {
    #[error("invalid format specification for an interval value")]
    IntervalFormat,
    #[error("invalid binary representation for type time with time zone")]
    InvalidZonedTime,
    #[error("invalid input syntax for type {ty}: \"{input}\"")]
    Invalid { ty: &'static str, input: String },
    #[error("date/time field value out of range: \"{0}\"")]
    Range(String),
    #[error("time zone displacement out of range: \"{0}\"")]
    Displacement(String),
    #[error("date/time field value out of range: \"{0}\"")]
    MonthDay(String),
    #[error("date out of range: \"{0}\"")]
    DateRange(String),
    #[error("timestamp out of range: \"{0}\"")]
    TimestampRange(String),
    #[error("timestamp out of range")]
    TimestampOverflow,
    #[error("date out of range for timestamp")]
    DateTimestampRange,
    #[error("timestamp cannot be NaN")]
    TimestampNaN,
    #[error("date field value out of range: {0}")]
    DateField(String),
    #[error("date out of range: {0}")]
    DateConstructorRange(String),
    #[error("time field value out of range: {0}")]
    TimeField(String),
    #[error("time zone \"{0}\" not recognized")]
    TimeZone(String),
    #[error("invalid input syntax for type numeric time zone: \"{0}\"")]
    NumericZone(String),
    #[error("numeric time zone \"{0}\" out of range")]
    NumericZoneRange(String),
    #[error("unit \"{unit}\" not supported for type {ty}")]
    Unsupported { ty: &'static str, unit: String },
    #[error("unit \"{unit}\" not recognized for type {ty}")]
    Unknown { ty: &'static str, unit: String },
}

impl TemporalError {
    /// The server hint attached to a conversion error.
    pub fn hint(&self) -> Option<&'static str> {
        if matches!(self, Self::NumericZone(_)) {
            return Some("Numeric time zones must have \"-\" or \"+\" as first character.");
        }
        if matches!(self, Self::IntervalFormat) {
            return Some("Intervals are not tied to specific calendar dates.");
        }
        matches!(self, Self::MonthDay(_))
            .then_some("Perhaps you need a different \"DateStyle\" setting.")
    }

    /// SQLSTATE used by both the wire error and the input validation functions.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Invalid { .. } | Self::IntervalFormat => "22007",
            Self::Range(_)
            | Self::MonthDay(_)
            | Self::DateRange(_)
            | Self::TimestampRange(_)
            | Self::TimestampOverflow
            | Self::DateTimestampRange
            | Self::TimestampNaN
            | Self::DateField(_)
            | Self::DateConstructorRange(_)
            | Self::TimeField(_) => "22008",
            Self::Displacement(_) => "22009",
            Self::InvalidZonedTime => "22P03",
            Self::Unknown { .. }
            | Self::TimeZone(_)
            | Self::NumericZone(_)
            | Self::NumericZoneRange(_) => "22023",
            Self::Unsupported { .. } => "0A000",
        }
    }
}
