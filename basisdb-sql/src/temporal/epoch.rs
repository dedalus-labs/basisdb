//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Storage and wire epochs for timestamps.
//!
//! Existing BasisDB rows use Unix microseconds. The final thirty years of
//! the Postgres range exceed `i64::MAX` on that axis. Represent those instants
//! in a disjoint band below the earliest value the previous chrono codec
//! could create. The extreme words remain the two infinities. Encoded
//! timestamps are opaque: use `timestamp_key` for comparisons and arithmetic.

use super::{TemporalError, timestamp::DAY};
use chrono::{DateTime, Utc};

pub(super) const PG_EPOCH: i64 = 946_684_800_000_000;
// Postgres 19 src/include/datatype/timestamp.h, bounds relative to 2000-01-01.
const MIN: i128 = -211_813_488_000_000_000 + PG_EPOCH as i128;
const END: i128 = 9_223_371_331_200_000_000 + PG_EPOCH as i128;
// There are 2^64 - 2 words after reserving the infinity sentinels.
const SHIFT: i128 = 2 * i64::MAX as i128;
// A UTC offset may move a temporary wall clock one day outside the SQL range.
const WALL_END: i128 = END + DAY as i128;
const _: () = assert!(WALL_END - SHIFT < DateTime::<Utc>::MIN_UTC.timestamp_micros() as i128);

/// Whether the encoded word is in the new band above the Unix i64 range.
pub fn extended_timestamp(value: i64) -> bool {
    value != i64::MIN && i128::from(value) < WALL_END - SHIFT
}

/// Return the chronological sort key. Finite instants are exact Unix
/// microseconds even across the boundary between the two storage bands.
pub fn timestamp_key(value: i64) -> i128 {
    match value {
        i64::MIN => i128::MIN,
        i64::MAX => i128::MAX,
        _ if extended_timestamp(value) => i128::from(value) + SHIFT,
        _ => i128::from(value),
    }
}

/// Split an inclusive chronological interval into disjoint signed-word
/// ranges for existing primary and secondary indexes. Each finite band
/// is monotone, but their physical order is reversed at the wrap point.
#[expect(
    clippy::cast_possible_truncation,
    reason = "both ends are clipped to their signed-word band before subtracting the bias"
)]
pub(crate) fn storage_ranges(low: i128, high: i128) -> impl Iterator<Item = (i64, i64)> {
    let sentinel = |word| (low..=high).contains(&timestamp_key(word)).then_some((word, word));
    let band = |start, end, bias: i128| {
        let left = low.max(start);
        let right = high.min(end);
        (left <= right).then(|| ((left - bias) as i64, (right - bias) as i64))
    };
    let edge = i128::from(i64::MAX);
    [
        sentinel(i64::MIN),
        band(edge, WALL_END - 1, SHIFT),
        band(WALL_END - SHIFT, edge - 1, 0),
        sentinel(i64::MAX),
    ]
    .into_iter()
    .flatten()
}

/// Convert Unix seconds as Postgres does for `to_timestamp(float8)`.
/// Negative and positive infinity map to their own timestamp sentinels.
#[expect(
    clippy::cast_possible_truncation,
    reason = "round to whole microseconds before converting"
)]
pub fn to_timestamp(seconds: f64) -> Result<i64, TemporalError> {
    if seconds.is_nan() {
        return Err(TemporalError::TimestampNaN);
    }
    if seconds.is_infinite() {
        return Ok(if seconds.is_sign_negative() { i64::MIN } else { i64::MAX });
    }
    let relative = ((seconds - 946_684_800.0) * 1_000_000.0).round_ties_even();
    let out_of_range = || {
        // PostgreSQL reports rejected epochs with %g. Their magnitude is
        // always at least 10^11, so six significant digits use positive exponents.
        let formatted = format!("{seconds:.5e}");
        let Some((digits, exponent)) = formatted.split_once('e') else {
            unreachable!("finite LowerExp values have an exponent");
        };
        let digits = digits.trim_end_matches('0').trim_end_matches('.');
        TemporalError::TimestampRange(format!("{digits}e+{exponent}"))
    };
    let unix = (relative as i128).checked_add(i128::from(PG_EPOCH)).ok_or_else(out_of_range)?;
    encode(unix).map_err(|_| out_of_range())
}

/// Convert the Postgres binary epoch to a stored timestamp, retaining infinities.
pub fn timestamp_from_wire(value: i64) -> Result<i64, TemporalError> {
    match value {
        i64::MIN | i64::MAX => Ok(value),
        _ => encode(i128::from(value) + i128::from(PG_EPOCH)),
    }
}

/// Convert a stored timestamp to signed microseconds from 2000-01-01.
pub fn timestamp_to_wire(value: i64) -> Result<i64, TemporalError> {
    match value {
        i64::MIN | i64::MAX => Ok(value),
        _ => i64::try_from(timestamp_key(value) - i128::from(PG_EPOCH))
            .map_err(|_| TemporalError::TimestampOverflow),
    }
}

/// Date comparisons can reach beyond the timestamp range. Keep finite
/// dates ordered between the infinities even if casting would overflow.
pub(crate) fn date_key(days: i64) -> i128 {
    match days {
        d if d == i64::from(i32::MIN) => i128::MIN,
        d if d == i64::from(i32::MAX) => i128::MAX,
        _ => (i128::from(days) + i128::from(super::date::UNIX_DAYS)) * i128::from(DAY),
    }
}

/// Interpret a civil key at the session displacement. Beyond the one-day
/// margin no displacement can change ordering against any valid instant.
pub(crate) fn local_key(local: i128, session: &str) -> Result<i128, TemporalError> {
    if !(MIN - i128::from(DAY)..WALL_END).contains(&local) {
        return Ok(local);
    }
    let offset = super::zone::resolve("", wall(local)?, session, session)?;
    Ok(local - i128::from(offset) * i128::from(super::timestamp::SECOND))
}

pub(crate) fn encode(value: i128) -> Result<i64, TemporalError> {
    if !(MIN..END).contains(&value) {
        return Err(TemporalError::TimestampOverflow);
    }
    wall(value)
}

/// A temporary civil time is checked against the SQL bounds after conversion
/// to UTC. No other values may consume either sentinel or an unused band.
pub(crate) fn wall(value: i128) -> Result<i64, TemporalError> {
    if !(MIN - i128::from(DAY)..WALL_END).contains(&value) {
        return Err(TemporalError::TimestampOverflow);
    }
    let stored = if value >= i128::from(i64::MAX) { value - SHIFT } else { value };
    i64::try_from(stored).map_err(|_| TemporalError::TimestampOverflow)
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "division by microseconds per day bounds both results by 86,400,000,000"
)]
pub(crate) fn split(value: i64) -> (i64, i64) {
    debug_assert!(super::finite_timestamp(value));
    let count = timestamp_key(value);
    (
        count.div_euclid(i128::from(DAY)) as i64 - super::date::UNIX_DAYS,
        count.rem_euclid(i128::from(DAY)) as i64,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::{format_timestamp, parse_timestamp};

    #[test]
    fn floating_epochs_keep_nonfinite_semantics() -> Result<(), TemporalError> {
        assert_eq!(to_timestamp(0.0)?, 0);
        assert_eq!(to_timestamp(-0.5)?, -500_000);
        assert_eq!(to_timestamp(f64::INFINITY)?, i64::MAX);
        assert_eq!(to_timestamp(f64::NEG_INFINITY)?, i64::MIN);
        assert_eq!(to_timestamp(f64::NAN), Err(TemporalError::TimestampNaN));
        assert_eq!(
            format_timestamp(to_timestamp(9_224_318_015_999.0)?),
            "294276-12-31 23:59:58.999552",
        );
        for (epoch, display) in [
            (9_224_318_016_000.0, "9.22432e+12"),
            (-210_866_803_201.0, "-2.10867e+11"),
            (1e100, "1e+100"),
            (f64::MAX, "1.79769e+308"),
        ] {
            assert_eq!(to_timestamp(epoch), Err(TemporalError::TimestampRange(display.into())));
        }
        Ok(())
    }

    #[test]
    fn physical_ranges_partition_chronological_bounds() -> Result<(), TemporalError> {
        let words = [
            i64::MIN,
            encode(MIN)?,
            0,
            i64::MAX - 1,
            encode(i128::from(i64::MAX))?,
            encode(END - 1)?,
            i64::MAX,
        ];
        for low in words.map(timestamp_key) {
            for high in words.map(timestamp_key) {
                for word in words {
                    let matches = storage_ranges(low, high)
                        .filter(|&(left, right)| (left..=right).contains(&word))
                        .count();
                    let expected = (low..=high).contains(&timestamp_key(word));
                    assert_eq!(matches, usize::from(expected), "{word} in {low}..={high}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn reserved_band_is_ordered_and_round_trips() -> Result<(), TemporalError> {
        let edge = i128::from(i64::MAX);
        let mut previous = i128::MIN;
        for utc in [MIN, -1, 0, edge - 1, edge, edge + 1, END - 1] {
            let word = encode(utc)?;
            assert_eq!(extended_timestamp(word), utc >= edge);
            assert_eq!(timestamp_key(word), utc);
            assert!(timestamp_key(word) > previous);
            previous = utc;
            assert_eq!(timestamp_from_wire(timestamp_to_wire(word)?)?, word);
            assert_eq!(parse_timestamp(&format_timestamp(word), 6, 0)?, word);
        }
        for sentinel in [i64::MIN, i64::MAX] {
            assert_eq!(timestamp_from_wire(sentinel)?, sentinel);
            assert_eq!(timestamp_to_wire(sentinel)?, sentinel);
        }
        for old in [
            DateTime::<Utc>::MIN_UTC.timestamp_micros(),
            DateTime::<Utc>::MAX_UTC.timestamp_micros(),
        ] {
            assert_eq!(timestamp_key(old), i128::from(old));
        }
        assert_eq!(format_timestamp(encode(END - 1)?), "294276-12-31 23:59:59.999999");
        assert_eq!(encode(END), Err(TemporalError::TimestampOverflow));
        Ok(())
    }
}
