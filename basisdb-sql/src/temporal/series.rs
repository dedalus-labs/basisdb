//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bounded series materialization. Stop at the caller's requested prefix
//! without advancing a potentially infinite series past its last needed row.

use crate::interval::{Interval, IntervalError as Error, add_to_timestamp};

// A read materializes one i64 per element. Limit this buffer to 512 KiB.
// DML uses an independent limit on the rows a transaction can modify.
const MAX_SERIES_ROWS: usize = 65_536;

/// Produce inclusive timestamps using calendar months, days and then
/// elapsed microseconds. A named zone applies to the calendar steps.
pub fn generate_series(
    start: i64,
    stop: i64,
    step: Interval,
    zone: Option<&str>,
    limit: Option<usize>,
) -> Result<Vec<i64>, Error> {
    if !step.is_finite() {
        return Err(Error::InvalidParameter("step size cannot be infinite"));
    }
    collect(
        start,
        |v| {
            if step.key() > 0 {
                super::timestamp_key(v) <= super::timestamp_key(stop)
            } else {
                super::timestamp_key(v) >= super::timestamp_key(stop)
            }
        },
        step.key(),
        limit,
        |t| add_to_timestamp(t, step, zone).map(Some),
    )
}

/// Integer series stop at the last representable value in their range.
pub fn integer_series(
    start: i64,
    stop: i64,
    step: i64,
    limit: Option<usize>,
) -> Result<Vec<i64>, Error> {
    collect(
        start,
        |v| if step > 0 { v <= stop } else { v >= stop },
        i128::from(step),
        limit,
        |n| Ok(n.checked_add(step)),
    )
}

fn collect(
    mut value: i64,
    within: impl Fn(i64) -> bool,
    step: i128,
    limit: Option<usize>,
    mut advance: impl FnMut(i64) -> Result<Option<i64>, Error>,
) -> Result<Vec<i64>, Error> {
    if step == 0 {
        return Err(Error::InvalidParameter("step size cannot equal zero"));
    }
    let mut rows = Vec::new();
    for index in 0..limit.unwrap_or(usize::MAX) {
        if index != 0 {
            let Some(next) = advance(value)? else { break };
            value = next;
        }
        if !within(value) {
            break;
        }
        if rows.len() == MAX_SERIES_ROWS {
            return Err(Error::SeriesLimit);
        }
        rows.push(value);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::{format_timestamptz, parse_timestamptz};

    #[test]
    fn read_series_can_exceed_the_write_batch_limit() -> Result<(), Error> {
        let rows = integer_series(1, 10_000, 1, None)?;
        assert_eq!(rows.len(), 10_000);
        assert_eq!(rows.last(), Some(&10_000));
        let tick = Interval { micros: 1, ..Interval::default() };
        assert_eq!(generate_series(1, 10_000, tick, None, None)?, rows);
        assert_eq!(integer_series(i64::MAX, i64::MIN, -1, Some(10_000))?.len(), 10_000);
        assert_eq!(integer_series(i64::MAX, i64::MIN, -1, None), Err(Error::SeriesLimit));
        let edge = i64::try_from(MAX_SERIES_ROWS).map_err(|_| Error::Overflow)?;
        assert_eq!(integer_series(1, edge, 1, None)?.len(), MAX_SERIES_ROWS);
        assert_eq!(integer_series(0, edge, 1, None), Err(Error::SeriesLimit));
        Ok(())
    }

    #[test]
    fn month_series_reapplies_the_zone_at_each_step() -> Result<(), Error> {
        let start = parse_timestamptz("2021-12-31 23:00+00", 6, 0)?;
        let stop = parse_timestamptz("2020-12-31 23:00+00", 6, 0)?;
        let step = Interval { months: -1, ..Interval::default() };
        let rows = generate_series(start, stop, step, Some("Europe/Warsaw"), None)?;
        assert_eq!(rows.len(), 13);
        assert_eq!(format_timestamptz(rows[6]), "2021-06-30 22:00:00+00");
        assert_eq!(rows[12], stop);
        Ok(())
    }

    #[test]
    fn series_bounds_distinguish_sql_prefix_from_resource_limit() -> Result<(), Error> {
        let step = Interval { months: 1, ..Interval::default() };
        let rows = generate_series(0, i64::MAX, step, None, Some(10))?;
        assert_eq!(rows.len(), 10);
        assert_eq!(format_timestamptz(rows[9]), "1970-10-01 00:00:00+00");
        assert_eq!(integer_series(i64::MAX - 1, i64::MAX, 1, None)?, [i64::MAX - 1, i64::MAX]);
        assert_eq!(integer_series(0, i64::MAX, 1, None), Err(Error::SeriesLimit));
        assert_eq!(integer_series(0, i64::MAX, 1, Some(0))?.len(), 0);
        assert_eq!(integer_series(2, 0, 1, None)?.len(), 0);
        assert_eq!(
            integer_series(0, 0, 0, None),
            Err(Error::InvalidParameter("step size cannot equal zero"))
        );
        for infinity in [Interval::INFINITY, Interval::NEG_INFINITY] {
            assert_eq!(
                generate_series(0, 0, infinity, None, None),
                Err(Error::InvalidParameter("step size cannot be infinite"))
            );
        }
        Ok(())
    }
}
