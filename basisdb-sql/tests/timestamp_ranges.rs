//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A timestamp seek returns the same rows as a scan, including when the
//! chronological range crosses the boundary of signed Unix microseconds.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Output {
    let statements = basisdb_sql::parse(sql).expect("parse statement");
    execute(db, &statements[0]).await.expect(sql)
}

async fn check(db: &Memory, predicate: &str, expected: &[i64]) {
    let sql = format!("SELECT id FROM events WHERE {predicate} ORDER BY id");
    let Output::Rows { rows, .. } = run(db, &sql).await else { panic!("expected rows") };
    let values: Vec<_> = expected.iter().map(|id| vec![Value::Int(*id)]).collect();
    assert_eq!(rows, values, "{sql}");
}

async fn verify(db: &Memory, ty: &str) {
    let ordinary = format!("{ty} '2000-01-01'");
    let wide = format!("{ty} '294276-12-31 23:59:59'");
    check(db, &format!("ts > {ordinary}"), &[2, 3, 5]).await;
    check(db, &format!("ts < {wide}"), &[1, 3, 4]).await;
    check(db, &format!("{wide} <= ts"), &[2, 5]).await;
    check(db, &format!("ts = {wide}"), &[2]).await;
    check(db, &format!("ts BETWEEN {ordinary} AND {wide}"), &[2, 3]).await;
    check(db, &format!("ts > {wide} AND ts <= {ordinary}"), &[]).await;
    check(db, &format!("ts >= {ty} '-infinity' AND ts < {ty} 'infinity'"), &[1, 2, 3, 4]).await;
    check(db, &format!("ts > {ty} 'infinity'"), &[]).await;
    check(db, &format!("ts < {ty} '-infinity'"), &[]).await;
    if ty == "timestamptz" {
        check(db, "ts > to_timestamp(9224318015999)", &[2, 5]).await;
    }
}

#[tokio::test]
async fn chronological_seeks_preserve_every_storage_band() {
    for ty in ["timestamp", "timestamptz"] {
        for index in ["PRIMARY KEY", "ASC", "DESC"] {
            let db = Memory::new();
            let primary = if index == "PRIMARY KEY" { "PRIMARY KEY" } else { "" };
            run(&db, &format!("CREATE TABLE events (id BIGINT, ts {ty} {primary})")).await;
            run(
                &db,
                "INSERT INTO events VALUES (1,'1997-01-01'), (2,'294276-12-31 23:59:59'),
                 (3,'2022-01-01'), (4,'-infinity'), (5,'infinity')",
            )
            .await;
            if primary.is_empty() {
                run(&db, "INSERT INTO events VALUES (6,NULL)").await;
                verify(&db, ty).await;
                run(&db, &format!("CREATE INDEX event_time ON events(ts {index})")).await;
            }
            verify(&db, ty).await;
            run(&db, &format!("DELETE FROM events WHERE ts > {ty} '2000-01-01'")).await;
            check(&db, "ts IS NOT NULL", &[1, 4]).await;
        }
    }
}

#[tokio::test]
async fn composite_seek_survives_failed_unique_writes() {
    let db = Memory::new();
    run(&db, "CREATE TABLE events (id BIGINT PRIMARY KEY, region BIGINT, ts TIMESTAMP(3))").await;
    run(
        &db,
        "INSERT INTO events VALUES
          (1,1,'294276-12-31'), (2,2,'2022-01-01'), (3,2,'1990-01-01')",
    )
    .await;
    run(&db, "CREATE UNIQUE INDEX event_time ON events(region,ts DESC)").await;
    let predicate = "region IN (1,2) AND ts >= timestamp '2000-01-01'";
    for sql in [
        "INSERT INTO events VALUES (4,2,'294276-12-31'), (5,1,'294276-12-31')",
        "UPDATE events SET ts=timestamp '2022-01-01' WHERE region=2",
    ] {
        let statements = basisdb_sql::parse(sql).expect("parse conflicting write");
        let error = execute(&db, &statements[0]).await.expect_err("duplicate key");
        assert_eq!(error.sqlstate(), "23505");
        check(&db, predicate, &[1, 2]).await;
    }
    run(&db, &format!("DELETE FROM events WHERE {predicate}")).await;
    check(&db, "ts IS NOT NULL", &[3]).await;
}

#[tokio::test]
async fn mixed_calendar_predicates_keep_their_units_across_indexes() {
    let db = Memory::new();
    run(&db, "CREATE TABLE events (id BIGINT PRIMARY KEY, ts timestamp(3) with time zone)").await;
    run(
        &db,
        "INSERT INTO events VALUES (1, timestamp '2000-01-01 00:00:00.1234'),
          (2, date '2020-10-05'), (3, 'infinity')",
    )
    .await;
    for indexed in [false, true] {
        if indexed {
            run(&db, "CREATE INDEX event_time ON events(ts)").await;
        }
        check(&db, "ts > date '2001-01-01'", &[2, 3]).await;
        check(&db, "ts = date '2020-10-05'", &[2]).await;
        check(&db, "ts < date '2202020-10-05'", &[1, 2]).await;
        check(&db, "date '2202020-10-05' < ts", &[3]).await;
        check(&db, "ts >= timestamp '2020-10-05'", &[2, 3]).await;
        check(&db, "ts < '2000-01-01 00:00:00.1234'", &[1]).await;
    }
}
