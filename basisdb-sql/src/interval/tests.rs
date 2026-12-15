//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The interval storage and arithmetic contracts.

use super::{
    DAY, HOUR, Interval, IntervalError as Error, IntervalStyle, SECOND, add_to_timestamp, age,
    date_bin, difference,
};
use crate::temporal::{format_timestamp, format_timestamptz, parse_timestamp, parse_timestamptz};

fn parse(text: &str) -> Result<Interval, Error> {
    Interval::parse(text, IntervalStyle::Postgres)
}

#[test]
fn ordering_and_identity_share_one_projection() -> Result<(), Error> {
    let month = parse("1 month")?;
    let days = parse("30 days")?;
    assert_eq!(month, days);
    assert_eq!(days, parse("720 hours")?);
    assert_ne!(month.encode(), days.encode());
    let largest = parse("2147483647 days 2147483647 months")?;
    assert!(largest.key() > i128::from(i64::MAX));
    assert!(largest < Interval::INFINITY);
    assert_eq!(largest.sub(largest)?, Interval::default());
    Ok(())
}

#[test]
fn independent_signs_and_full_width_components_round_trip() -> Result<(), Error> {
    for text in [
        "-2147483648 months",
        "-2147483648 days",
        "-9223372036854775808 us",
        "0.1 seconds",
        "-2 years 1 mon -2 days 03:04:05.012300",
        "0",
        "infinity",
        "-infinity",
    ] {
        let value = parse(text)?;
        let wire = value.encode();
        assert_eq!(Interval::decode(&wire)?.encode(), wire);
        assert_eq!(Interval::decode(&wire[..15]), Err(Error::Binary));
        assert_eq!(parse(&value.format(IntervalStyle::Postgres))?.encode(), wire);
    }
    Ok(())
}

#[test]
fn date_parts_and_qualifiers_preserve_precision() -> Result<(), Error> {
    let interval = parse("P1Y2M3DT4H5M6.7S")?;
    assert_eq!(interval.format(IntervalStyle::SqlStandard), "+1-2 +3 +4:05:06.7");
    assert_eq!(
        interval.format(IntervalStyle::PostgresVerbose),
        "@ 1 year 2 mons 3 days 4 hours 5 mins 6.7 secs"
    );
    assert_eq!(interval.format(IntervalStyle::Iso8601), "P1Y2M3DT4H5M6.7S");
    assert_eq!(interval.extract("second")?.as_deref(), Some("6.700000"));
    assert_eq!(parse("1 year")?.extract("epoch")?.as_deref(), Some("31557600.000000"));
    assert_eq!(Interval::INFINITY.extract("week")?, None);
    assert_eq!(Interval::NEG_INFINITY.extract("hour")?.as_deref(), Some("-Infinity"));
    let q = Interval::parse_with(
        "1 2:03.4567",
        IntervalStyle::Postgres,
        Some("minute"),
        Some("second"),
        Some(2),
    )?;
    assert_eq!(q.format(IntervalStyle::Postgres), "1 day 00:02:03.46");
    assert_eq!(Interval::parse("-1 1:00", IntervalStyle::SqlStandard)?.micros, -HOUR);
    assert_eq!(parse("-1 1:00")?.micros, HOUR);
    Ok(())
}

#[test]
fn integral_overflow_is_distinct_from_invalid_syntax() -> Result<(), Error> {
    for (text, state) in [
        ("garbage", "22007"),
        ("1 2", "22007"),
        ("1:20:05 5 microseconds", "22007"),
        ("2147483648 days", "22015"),
        ("2147483647 years", "22008"),
        ("P.Y0M3DT4H5M6S", "22007"),
    ] {
        assert_eq!(parse(text).map_err(|e| e.sqlstate()), Err(state), "{text}");
    }
    let least = parse("-2147483648 months")?;
    assert_eq!(least.neg(), Err(Error::Overflow));
    assert_eq!(least.sub(least)?, Interval::default());
    assert_eq!(parse("1 hour")?.div(0.0), Err(Error::DivideByZero));
    assert_eq!(Interval::INFINITY.sub(Interval::INFINITY), Err(Error::Overflow));
    assert_eq!(Interval::NEG_INFINITY.mul(-1.0)?, Interval::INFINITY);
    assert_eq!(
        parse("1 month -1 hour")?.justify_interval()?.encode(),
        parse("29 days 23 hours")?.encode()
    );
    Ok(())
}

#[test]
fn calendar_steps_precede_elapsed_time() -> Result<(), Error> {
    let leap = parse_timestamp("2024-01-31 13:00", 6, 0)?;
    let later = add_to_timestamp(leap, parse("1 mon")?, None)?;
    assert_eq!(format_timestamp(later), "2024-02-29 13:00:00");
    assert_eq!(age(later, leap, None)?.days, 29);
    let zone = Some("America/New_York");
    let t = parse_timestamptz("2024-03-09 12:00 America/New_York", 6, 0)?;
    let next = add_to_timestamp(t, parse("1 day")?, zone)?;
    assert_eq!(format_timestamptz(next), "2024-03-10 16:00:00+00");
    assert_eq!(difference(next, t)?.micros, 23 * HOUR);
    assert_eq!(age(next, t, zone)?.days, 1);
    assert_eq!(add_to_timestamp(t, parse("24 hours")?, zone)?, t + DAY);
    Ok(())
}

#[test]
fn bins_round_down_before_the_origin() -> Result<(), Error> {
    let stride = parse("15 minutes")?;
    assert_eq!(date_bin(stride, -SECOND, 0)?, -900 * SECOND);
    assert_eq!(date_bin(stride, -900 * SECOND, 0)?, -900 * SECOND);
    assert_eq!(date_bin(parse("1 month")?, 0, 0), Err(Error::CalendarStride));
    Ok(())
}

#[test]
fn constructors_check_components_before_combining() -> Result<(), Error> {
    assert_eq!(
        super::make_interval([1, -1, 5, -7, 25, -180], 0.0)?.encode(),
        parse("11 months 28 days 22 hours")?.encode()
    );
    assert_eq!(super::make_interval([0; 6], f64::INFINITY), Err(Error::Overflow));
    assert_eq!(super::make_interval([0; 6], 1e308), Err(Error::FloatOverflow));
    assert_eq!(super::make_interval([0, 0, 0, 0, 0, 1], 9_223_372_036_800.0), Err(Error::Overflow));
    Ok(())
}

#[test]
fn clocks_wrap_without_reinterpreting_calendar_days() -> Result<(), Error> {
    let span = parse("1 month 2 days -1 hour")?;
    assert_eq!(span.to_time()?, 23 * HOUR);
    assert_eq!(span.add_to_time(0)?, 23 * HOUR);
    assert_eq!(span.subtract_from_time(23 * HOUR)?, 0);
    assert_eq!(Interval::INFINITY.to_time(), Err(Error::InfiniteTimeCast));
    assert_eq!(Interval::NEG_INFINITY.add_to_time(0), Err(Error::InfiniteTimeAdd));
    Ok(())
}

#[test]
fn wide_timestamp_differences_cross_storage_bands() -> Result<(), Error> {
    let upper = parse_timestamp("294276-12-31 23:59:59", 6, 0)?;
    let start = parse_timestamp("1999-12-23 19:59:04.224193", 6, 0)?;
    assert_eq!(difference(upper, start)?.key(), i128::from(i64::MAX));
    assert_eq!(difference(upper, start - 1), Err(Error::Overflow));
    let distant = parse_timestamp("4000-12-20 BC", 6, 0)?;
    assert_eq!(date_bin(parse("15 minutes")?, upper, distant), Err(Error::Overflow));
    Ok(())
}

#[test]
fn interval_zone_uses_whole_seconds_and_preserves_infinite_timestamps() -> Result<(), Error> {
    let style = IntervalStyle::Postgres;
    let civil = parse_timestamp("2010-01-02 03:04:05", 6, 0)?;
    let offset = parse("1 hour 4.9 seconds")?;
    let instant = offset.timezone(civil, false, style)?;
    assert_eq!(format_timestamp(instant), "2010-01-02 02:04:01");
    assert_eq!(offset.timezone(instant, true, style)?, civil);
    assert_eq!(Interval::NEG_INFINITY.timezone(i64::MAX, false, style)?, i64::MAX);
    assert_eq!(parse("1 month")?.zone_seconds(style), Err(Error::CalendarZone("1 mon".into())));
    let invalid = Interval::INFINITY.timezone(civil, true, style);
    assert_eq!(invalid, Err(Error::InfiniteZone("infinity".into())));
    Ok(())
}
