//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Constant NULLs can remove row-dependent work. They cannot suppress
//! an error in the independent constant expressions that precede it.

#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let stmts = basisdb_sql::parse(sql).expect("parse SQL");
    execute(db, &stmts[0]).await
}

async fn fixture() -> Memory {
    let db = Memory::new();
    run(&db, "CREATE TABLE amounts(n int)").await.expect("table");
    run(&db, "INSERT INTO amounts VALUES(0), (1)").await.expect("rows");
    db
}

async fn rows(db: &Memory, sql: &str) -> Vec<Vec<Value>> {
    let Output::Rows { rows, .. } = run(db, sql).await.expect(sql) else {
        panic!("missing rows for {sql}")
    };
    rows
}

#[tokio::test]
async fn strict_null_skips_only_the_unneeded_row_operand() {
    let db = fixture().await;
    let sql = "SELECT n/0 * NULL::int, n/0 = NULL, NULL IN (n/0, 3), NULL BETWEEN n/0 AND 3,
                      nullif(NULL::int, n/0), n/0 BETWEEN NULL AND NULL FROM amounts";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Null; 6]; 2]);
    for sql in [
        "SELECT 1/0 * NULL::int FROM amounts",
        "SELECT NULL = 1/0 FROM amounts",
        "SELECT NULL IN (1/0, 2) FROM amounts",
        "SELECT n/0 NOT BETWEEN NULL AND 5 FROM amounts",
        "SELECT n/0 BETWEEN NULL AND 5 FROM amounts",
        "SELECT sum(1/0) * NULL FROM amounts",
    ] {
        assert_eq!(run(&db, sql).await.expect_err(sql).sqlstate(), "22012", "{sql}");
    }
}

#[tokio::test]
async fn keep_only_true_is_distinct_from_projecting_a_boolean() {
    let db = fixture().await;
    for sql in [
        "SELECT n FROM amounts WHERE n/0 BETWEEN NULL AND 1",
        "SELECT n FROM amounts WHERE NOT (n/0 NOT BETWEEN 1 AND NULL)",
        "SELECT n FROM amounts WHERE n/0 = 0 AND NULL",
        "SELECT n FROM amounts WHERE n/0 = 3 GROUP BY n HAVING NULL IS NOT NULL",
        "SELECT n FROM amounts WHERE n/0 = 3 GROUP BY n HAVING n IS NULL",
    ] {
        assert!(rows(&db, sql).await.is_empty(), "{sql}");
    }
    assert_eq!(
        rows(&db, "SELECT n BETWEEN NULL AND 0 FROM amounts ORDER BY n").await,
        vec![vec![Value::Null], vec![Value::Bool(false)]],
    );
}

#[tokio::test]
async fn disappearing_aggregates_preserve_global_cardinality() {
    let db = fixture().await;
    for sql in [
        "SELECT sum(n/0) * NULL FROM amounts",
        "SELECT 1/(count(*)-2) * NULL FROM amounts",
        "SELECT 1/count(*) * NULL FROM amounts WHERE n < 0",
    ] {
        assert_eq!(rows(&db, sql).await, vec![vec![Value::Null]], "{sql}");
    }
    let sql = "SELECT CASE 2 WHEN 1 THEN sum(1/0) ELSE 7 END, count(*), sum(n) FROM amounts";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Int(7), Value::Int(2), Value::Int(1)]]);
    let invalid = "SELECT n * NULL, count(*) FROM amounts";
    assert_eq!(run(&db, invalid).await.expect_err(invalid).sqlstate(), "42803");
}

#[tokio::test]
async fn independent_faults_and_tied_predicates_keep_their_order() {
    let db = fixture().await;
    for sql in [
        "SELECT n FROM amounts WHERE 1 / 0 = 0 GROUP BY n HAVING false",
        "SELECT n FROM amounts WHERE n / 0 IS NOT NULL AND n NOT BETWEEN -1 AND NULL",
        "SELECT 62 / -coalesce(0, count(*)) * NULL::real",
        "SELECT CASE sum(1 / 0) WHEN NULL THEN NULL ELSE 2 END FROM amounts",
    ] {
        assert_eq!(run(&db, sql).await.expect_err(sql).sqlstate(), "22012", "{sql}");
    }
    for sql in [
        "SELECT n FROM amounts WHERE n / 0 + 1 IS NOT NULL AND n NOT BETWEEN -1 AND NULL",
        "SELECT n FROM amounts WHERE n / 0 = 0 GROUP BY n HAVING NOT n IS NOT NULL",
        "SELECT n FROM amounts WHERE n NOT IN (n / 0, -1, NULL)",
    ] {
        assert!(rows(&db, sql).await.is_empty(), "{sql}");
    }
    assert_eq!(
        rows(&db, "SELECT n FROM amounts WHERE n NOT BETWEEN 2 AND n/0 ORDER BY n").await,
        vec![vec![Value::Int(0)], vec![Value::Int(1)]],
    );
}

#[tokio::test]
async fn surviving_aggregates_keep_their_projection_having_and_sort_slots() {
    use Value::Int;
    let db = fixture().await;
    let sql = "SELECT n, count(*), CASE WHEN 2=1 THEN sum(1/0) ELSE sum(n) END
               FROM amounts GROUP BY n HAVING count(*) > 0 ORDER BY max(n) DESC";
    assert_eq!(
        rows(&db, sql).await,
        vec![vec![Int(1), Int(1), Int(1)], vec![Int(0), Int(1), Int(0)]]
    );
}
