//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Postgres INTERVAL. Calendar months and days cannot be collapsed into a
//! duration without a reference date. Only equality and ordering project
//! them onto a scalar. Arithmetic and the wire codec keep them separate.

mod arithmetic;
mod calendar;
mod fields;
mod parse;
mod render;

#[cfg(test)]
mod tests;

pub use arithmetic::make_interval;
pub use calendar::{add_to_timestamp, age, date_bin, difference};

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// The three independently signed Postgres interval components.
#[derive(Debug, Default, Clone, Copy)]
pub struct Interval {
    /// Calendar months, including whole years.
    pub months: i32,
    /// Calendar days. A local day can vary in elapsed length.
    pub days: i32,
    /// Elapsed microseconds. Hours are not limited to a day.
    pub micros: i64,
}

/// The session's interval input and output convention.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub enum IntervalStyle {
    #[default]
    Postgres,
    PostgresVerbose,
    SqlStandard,
    Iso8601,
}

/// Errors shared by binding, arithmetic and the non-throwing input API.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
pub enum IntervalError {
    #[error("invalid input syntax for type interval: \"{0}\"")]
    Invalid(String),
    #[error("interval field value out of range: \"{0}\"")]
    Field(String),
    #[error("interval out of range")]
    Overflow,
    #[error("division by zero")]
    DivideByZero,
    #[error("value out of range: overflow")]
    FloatOverflow,
    #[error("invalid binary representation for type interval")]
    Binary,
    #[error("unit \"{0}\" not supported for type interval")]
    Unsupported(String),
    #[error("unit \"{0}\" not supported for type interval")]
    WeekTruncation(String),
    #[error("unit \"{0}\" not recognized for type interval")]
    Unknown(String),
    #[error("{0}")]
    InvalidParameter(&'static str),
    #[error("Query exceeded the limit on generated series rows.")]
    SeriesLimit,
    #[error("timestamp out of range")]
    Timestamp,
    #[error("cannot convert infinite interval to time")]
    InfiniteTimeCast,
    #[error("cannot add infinite interval to time")]
    InfiniteTimeAdd,
    #[error("cannot subtract infinite interval from time")]
    InfiniteTimeSubtract,
    #[error("interval time zone \"{0}\" must be finite")]
    InfiniteZone(String),
    #[error("interval time zone \"{0}\" must not include months or days")]
    CalendarZone(String),
    #[error("origin out of range")]
    Origin,
    #[error("timestamps cannot be binned into infinite intervals")]
    InfiniteStride,
    #[error("timestamps cannot be binned into intervals containing months or years")]
    CalendarStride,
    #[error(transparent)]
    Temporal(#[from] crate::temporal::TemporalError),
}

impl IntervalError {
    /// SQLSTATE used by the wire protocol.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Invalid(_) => "22007",
            Self::Field(_) => "22015",
            Self::InfiniteTimeCast
            | Self::InfiniteTimeAdd
            | Self::InfiniteTimeSubtract
            | Self::Origin
            | Self::InfiniteStride
            | Self::Overflow
            | Self::Timestamp => "22008",
            Self::DivideByZero => "22012",
            Self::FloatOverflow => "22003",
            Self::SeriesLimit => "54000",
            Self::Binary => "22P03",
            Self::CalendarStride | Self::Unsupported(_) | Self::WeekTruncation(_) => "0A000",
            Self::Unknown(_)
            | Self::InvalidParameter(_)
            | Self::InfiniteZone(_)
            | Self::CalendarZone(_) => "22023",
            Self::Temporal(error) => error.sqlstate(),
        }
    }
}

impl Interval {
    /// The Postgres 19 positive infinity sentinel.
    pub const INFINITY: Self = Self { months: i32::MAX, days: i32::MAX, micros: i64::MAX };
    /// The Postgres 19 negative infinity sentinel.
    pub const NEG_INFINITY: Self = Self { months: i32::MIN, days: i32::MIN, micros: i64::MIN };

    /// The two sentinel tuples alone are nonfinite.
    pub fn is_finite(self) -> bool {
        !matches!(
            (self.months, self.days, self.micros),
            (i32::MAX, i32::MAX, i64::MAX) | (i32::MIN, i32::MIN, i64::MIN)
        )
    }

    /// Finite arithmetic must never overflow into either infinity sentinel.
    fn finite(self) -> Result<Self, IntervalError> {
        if self.is_finite() { Ok(self) } else { Err(IntervalError::Overflow) }
    }

    /// Postgres compares on a 30-day month without narrowing large durations.
    pub fn key(self) -> i128 {
        (i128::from(self.months) * 30 + i128::from(self.days)) * i128::from(DAY)
            + i128::from(self.micros)
    }

    /// PostgreSQL `interval_hash` deliberately hashes the low 64 bits of
    /// the comparison key with hashint8 for historical compatibility.
    pub(crate) fn postgres_hash(self) -> i32 {
        let bytes = self.key().to_le_bytes();
        let (words, _) = bytes.as_chunks::<4>();
        let low = u32::from_le_bytes(words[0]);
        let high = u32::from_le_bytes(words[1]);
        let folded = low ^ if high.cast_signed() < 0 { !high } else { high };
        // Jenkins finalizer used by hash_bytes_uint32 in src/common/hashfn.c.
        let seed = 0x9e37_79b9_u32 + 4 + 3_923_095;
        let (mut a, mut b, mut c) = (seed.wrapping_add(folded), seed, seed);
        for shift in [14, 11, 25, 16, 4, 14, 24] {
            let mixed = (c ^ b).wrapping_sub(b.rotate_left(shift));
            (a, b, c) = (b, mixed, a);
        }
        b.cast_signed()
    }

    /// Postgres binary order is elapsed microseconds, days and months.
    pub fn encode(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16);
        out.extend_from_slice(&self.micros.to_be_bytes());
        out.extend_from_slice(&self.days.to_be_bytes());
        out.extend_from_slice(&self.months.to_be_bytes());
        out
    }

    /// Decode exactly one 16-byte interval, preserving independent signs.
    pub fn decode(bytes: &[u8]) -> Result<Self, IntervalError> {
        let (micros, rest) = bytes.split_first_chunk().ok_or(IntervalError::Binary)?;
        let (days, months) = rest.split_first_chunk().ok_or(IntervalError::Binary)?;
        Ok(Self {
            micros: i64::from_be_bytes(*micros),
            days: i32::from_be_bytes(*days),
            months: i32::from_be_bytes(months.try_into().map_err(|_| IntervalError::Binary)?),
        })
    }
}

impl Ord for Interval {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

impl PartialOrd for Interval {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Interval {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}
impl Eq for Interval {}

impl Hash for Interval {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}
