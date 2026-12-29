//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The binder chooses temporal operators by SQL type despite shared scalar encodings.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn query(sql: &str) -> Result<Output, ServeError> {
    let statements = basisdb_sql::parse(sql).expect("parse statement");
    execute(&Memory::new(), &statements[0]).await
}

async fn truth(sql: &str) {
    let Output::Rows { rows, .. } = query(sql).await.expect(sql) else { panic!("expected rows") };
    assert_eq!(rows, vec![vec![Value::Bool(true)]], "{sql}");
}

#[tokio::test]
async fn elapsed_arithmetic_normalizes_time_without_dropping_the_zone() {
    for sql in [
        "SELECT time '23:40' + interval '1 day 30 min' = time '00:10'",
        "SELECT interval '1 month -30 min' + time '00:10' = time '23:40'",
        "SELECT time '00:10' - interval '30 min' = time '23:40'",
        "SELECT time '23:59' - time '23:00' = interval '59 minutes'",
        "SELECT date '2024-01-31' + interval '1 month' = timestamp '2024-02-29'",
        "SELECT interval '5 days' / '2' = interval '2 days 12 hours'",
        "SELECT interval '2 hours' * '1.5' = interval '3 hours'",
        "SELECT timetz '23:40-07' + interval '30 min' = timetz '00:10-07'",
        "SELECT timetz '12:00+01' < timetz '11:00+00'",
        "SELECT timetz '00:00+01' < timetz '23:00+00'",
    ] {
        truth(sql).await;
    }
}

#[tokio::test]
async fn timezone_uses_the_offset_direction_of_its_source_type() {
    for sql in [
        "SELECT timezone(interval '1:00', timestamp '2010-01-02 03:04') = timestamptz '2010-01-02 02:04+00'",
        "SELECT timezone(interval '-07:15', timestamptz '2010-01-02 03:04+02') = timestamp '2010-01-01 17:49'",
        "SELECT timezone(interval '1:00', time '03:04') = timetz '04:04+01'",
        "SELECT timezone(interval '1:00', timetz '03:04+02') = timetz '02:04+01'",
        "SELECT timetz '03:04+02' AT TIME ZONE 'UTC+10' = timetz '15:04-10'",
        "SELECT timezone(interval '-infinity', timestamp 'infinity') = timestamptz 'infinity'",
    ] {
        truth(sql).await;
    }
}

#[tokio::test]
async fn invalid_interval_operations_report_their_own_sqlstate() {
    for (sql, code) in [
        ("SELECT time '01:23' + interval 'infinity'", "22008"),
        ("SELECT timetz '01:23+02' - interval '-infinity'", "22008"),
        ("SELECT interval 'infinity' / 'infinity'", "22008"),
        ("SELECT interval 'infinity' * 'nan'", "22008"),
        ("SELECT timezone(interval 'infinity', timestamp '1995-08-06')", "22023"),
        ("SELECT timezone(interval '1 month', timetz '12:34+02')", "22023"),
        ("SELECT '15:36:39 America/New_York'::timetz", "22007"),
    ] {
        assert_eq!(query(sql).await.expect_err(sql).sqlstate(), code, "{sql}");
    }
}

#[tokio::test]
async fn date_arithmetic_promotes_before_applying_infinite_intervals() {
    for sql in [
        "SELECT date '2020-02-28' + interval 'infinity' = timestamp 'infinity'",
        "SELECT date '2020-02-28' - interval 'infinity' = timestamp '-infinity'",
        "SELECT date 'infinity' - interval '-infinity' = timestamp 'infinity'",
        "SELECT date '-infinity' + interval '-infinity' = timestamp '-infinity'",
        "SELECT interval '1 day' + date '-infinity' = timestamp '-infinity'",
        "SELECT date '2020-03-01' - interval '1 day 01:00' = timestamp '2020-02-28 23:00'",
    ] {
        truth(sql).await;
    }
    for sql in [
        "SELECT date 'infinity' + interval '-infinity'",
        "SELECT date '-infinity' - interval '-infinity'",
    ] {
        let error = query(sql).await.expect_err(sql);
        assert_eq!(error.sqlstate(), "22008");
        assert_eq!(error.to_string(), "timestamp out of range");
    }
}

#[tokio::test]
async fn validate_interval_truncation_units_even_for_infinities() {
    let invalid =
        query("SELECT date_trunc('ago', interval 'infinity')").await.expect_err("invalid unit");
    assert_eq!(invalid.sqlstate(), "22023");
    assert_eq!(invalid.to_string(), "unit \"ago\" not recognized for type interval");
    let week = query("SELECT date_trunc('week', interval '-infinity')")
        .await
        .expect_err("fractional weeks");
    assert_eq!(week.sqlstate(), "0A000");
}

#[tokio::test]
async fn date_and_clock_construction_crosses_the_unix_storage_boundary() {
    for sql in [
        "SELECT date '294247-01-10' + time '05:00' = timestamp '294247-01-10 05:00'",
        "SELECT make_timestamp(294247,1,10,5,0,0) = timestamp '294247-01-10 05:00'",
        "SELECT make_timestamptz(294247,1,10,5,0,0,'UTC') = timestamptz '294247-01-10 05:00+00'",
        "SELECT date '1994-01-01' + timetz '11:00-5' = timestamptz '1994-01-01 16:00+00'",
        "SELECT timestamptz(date '1994-01-01',timetz '11:00-5') = timestamptz '1994-01-01 16:00+00'",
        "SELECT date '1994-01-01' - time '01:30' = timestamp '1993-12-31 22:30'",
        "SELECT time '23:00'::interval = interval '23 hours'",
        "SELECT timestamptz '2020-01-01 03:05+01'::timetz = timetz '02:05+00'",
        "SELECT timestamptz '2020-01-01 03:05+01'::time = time '02:05'",
        "SELECT timestamptz '2020-01-01 00:05+01'::date = date '2019-12-31'",
        "SELECT timestamp 'infinity'::time IS NULL",
        "SELECT timestamp 'infinity'::date = date 'infinity'",
    ] {
        truth(sql).await;
    }
}

#[tokio::test]
async fn compact_calendar_and_clock_fields_obey_zone_and_sign_syntax() {
    for sql in [
        "SELECT time 'T05:06:07' = time '050607'",
        "SELECT timetz 'J2452271 T040506.789 America/Los_Angeles' = timetz '04:05:06.789-08'",
        "SELECT timestamptz '20011227T040506.789+08' = timestamptz '2001-12-26 20:05:06.789+00'",
        "SELECT timestamptz 'J2452271.5-08' = timestamptz '2001-12-27 20:00+00'",
        "SELECT timestamptz '2001-12-27 allballs' = timestamptz '2001-12-27 00:00+00'",
        "SELECT timestamptz '2001-12-27 04:05 MET DST' = timestamptz '2001-12-27 02:05+00'",
        "SELECT interval '1 month - 1 second' = interval '1 month -00:00:01'",
        "SELECT interval '2 days - 12:34:56' = interval '1 day 11:25:04'",
    ] {
        truth(sql).await;
    }
    for (sql, code) in [
        ("SELECT timestamp 'epoch 01:01:01'", "22007"),
        ("SELECT time 'T04'", "22007"),
        ("SELECT CAST(timetz '01:02-08' AS interval)", "42846"),
        ("SELECT CAST(interval '01:02' AS timetz)", "42846"),
    ] {
        assert_eq!(query(sql).await.expect_err(sql).sqlstate(), code, "{sql}");
    }
}

#[tokio::test]
async fn periods_normalize_reversed_ends_and_preserve_sql_unknown() {
    for sql in [
        "SELECT (time '04:00', time '00:00') OVERLAPS (time '02:30', interval '1 hour')",
        "SELECT NOT ((time '00:00', interval '1 hour') OVERLAPS (time '01:00', time '02:00'))",
        "SELECT (date '2021-01-01', date '2021-01-01') OVERLAPS (date '2021-01-01', interval '1 day')",
        "SELECT (time '00:00', time '04:00') OVERLAPS (NULL::time, time '01:00')",
        "SELECT ((time '00:00', time '04:00') OVERLAPS (NULL::time, time '05:00')) IS NULL",
        "SELECT ((NULL::time, NULL::time) OVERLAPS (time '00:00', time '01:00')) IS NULL",
        "SELECT (timestamp '2001-01-01', timestamp '294276-12-31') OVERLAPS (timestamp '2012-01-01', interval '1 day')",
    ] {
        truth(sql).await;
    }
}
