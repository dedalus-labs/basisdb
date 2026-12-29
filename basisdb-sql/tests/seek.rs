//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Index selection must preserve SQL equality and return the original value.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Output {
    let statements = basisdb_sql::parse(sql).expect("parse statement");
    execute(db, &statements[0]).await.expect(sql)
}

async fn rows(db: &Memory, sql: &str) -> Vec<Vec<Value>> {
    let Output::Rows { rows, .. } = run(db, sql).await else { panic!("expected rows") };
    rows
}

#[tokio::test]
async fn compare_integers_with_decimal_bounds() {
    let db = Memory::new();
    run(&db, "CREATE TABLE t (id int, i int)").await;
    run(&db, "INSERT INTO t VALUES (1, 1), (2, 2), (3, NULL)").await;
    let query = "SELECT id FROM t WHERE i=1.0 OR i=2.0 ORDER BY id";
    let range = "SELECT id FROM t WHERE i>=1.5";
    let expected = rows(&db, query).await;
    assert_eq!(expected.len(), 2);
    let upper = rows(&db, range).await;
    assert_eq!(upper, vec![vec![Value::Int(2)]]);
    run(&db, "CREATE INDEX by_i ON t (i)").await;
    assert_eq!(rows(&db, query).await, expected);
    assert_eq!(rows(&db, range).await, upper);
}

#[tokio::test]
async fn equivalent_intervals_retain_their_fields() {
    let db = Memory::new();
    run(&db, "CREATE TABLE terms (id int PRIMARY KEY, span interval)").await;
    run(&db, "INSERT INTO terms VALUES (1, '1 month'), (2,'30 days'), (3, '31 days')").await;
    let sql = "SELECT span FROM terms WHERE span = interval '30 days' ORDER BY id";
    let expected = rows(&db, sql).await;
    assert_eq!(expected.len(), 2);
    assert_ne!(expected[0], expected[1]);
    run(&db, "CREATE INDEX durations ON terms (span DESC)").await;
    assert_eq!(rows(&db, sql).await, expected);
}

#[tokio::test]
async fn comparison_and_hash_agree_across_calendar_representations() {
    let db = Memory::new();
    run(&db, "CREATE TABLE spans(id int PRIMARY KEY, d interval)").await;
    run(&db, "INSERT INTO spans VALUES (1,'1 month'),(2,'30 days'),(3,'1 year'),(4,NULL)").await;
    let pairs = "SELECT a.id,b.id FROM spans a JOIN spans b ON a.d=b.d ORDER BY 1,2";
    let expected: Vec<_> = [(1, 1), (1, 2), (2, 1), (2, 2), (3, 3)]
        .map(|(a, b)| vec![Value::Int(a), Value::Int(b)])
        .into();
    assert_eq!(rows(&db, pairs).await, expected);
    let hash = "SELECT interval_hash(d) FROM spans ORDER BY id";
    let hashes = rows(&db, hash).await;
    assert_eq!(hashes[0], vec![Value::Int(1_574_789_525)]);
    assert_eq!(hashes[0], hashes[1]);
    assert_eq!(hashes[3], vec![Value::Null]);
    let sorted = "SELECT d FROM spans ORDER BY d";
    let before = rows(&db, sorted).await;
    run(&db, "CREATE INDEX spans_by_d ON spans(d)").await;
    assert_eq!(rows(&db, sorted).await, before);
    assert_eq!(rows(&db, pairs).await, expected);
    let equivalent =
        "SELECT id FROM spans WHERE d=interval '1 month' OR d=interval '30 days' ORDER BY 1";
    assert_eq!(rows(&db, equivalent).await, vec![vec![Value::Int(1)], vec![Value::Int(2)]]);
}

#[tokio::test]
async fn writes_maintain_hash_entries_and_constraints_together() {
    let db = Memory::new();
    run(&db, "CREATE TABLE objects(id int PRIMARY KEY, n int UNIQUE, group_id int)").await;
    run(&db, "INSERT INTO objects VALUES (1,1,10),(2,2,10),(3,NULL,NULL),(4,NULL,40)").await;
    run(&db, "CREATE INDEX buckets ON objects USING HASH(group_id)").await;
    let matching = "SELECT id FROM objects WHERE group_id=10 ORDER BY id";
    let original = rows(&db, matching).await;
    assert_eq!(original.len(), 2);
    for sql in ["UPDATE objects SET n=1, group_id=20 WHERE id=2", "DROP INDEX objects_n_key"] {
        let stmt = basisdb_sql::parse(sql).expect("parse");
        execute(&db, &stmt[0]).await.expect_err("must preserve unique constraint");
    }
    assert_eq!(rows(&db, matching).await, original);
    run(&db, "UPDATE objects SET group_id=20 WHERE id=2").await;
    assert_eq!(rows(&db, matching).await, vec![vec![Value::Int(1)]]);
    run(&db, "DELETE FROM objects WHERE group_id=10").await;
    assert_eq!(rows(&db, matching).await, Vec::<Vec<Value>>::new());
    assert_eq!(
        rows(&db, "SELECT id FROM objects WHERE group_id IS NULL").await,
        vec![vec![Value::Int(3)]]
    );
}

#[tokio::test]
async fn distinct_input_and_distinct_output_are_independent() {
    let db = Memory::new();
    run(&db, "CREATE TABLE t (g int, v int)").await;
    run(&db, "INSERT INTO t VALUES (1,1),(1,2),(1,1),(2,2),(2,1),(2,NULL)").await;
    let sql = "SELECT DISTINCT sum(DISTINCT +v), avg(DISTINCT v) FROM t GROUP BY g";
    assert_eq!(
        rows(&db, sql).await,
        vec![vec![Value::Int(3), Value::Str("1.5000000000000000".into())]]
    );
    let sql = "SELECT count(*) FROM t WHERE v IN (g+1, -g, NULL)";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Int(1)]]);
    let sql = "SELECT NULLIF(1, NULL), NULLIF(1, 1.0), 20.00/3, -1.0/3, 10.5/0.000030, 0.1234/1.0, 0.00/0.03";
    let expected = [
        "6.6666666666666667",
        "-0.33333333333333333333",
        "350000.000000000000",
        "0.12340000000000000000",
        "0.0000000000000000",
    ];
    let mut values = vec![Value::Int(1), Value::Null];
    values.extend(expected.map(|s| Value::Str(s.into())));
    assert_eq!(rows(&db, sql).await, vec![values]);
}

#[tokio::test]
async fn parenthesized_join_preserves_scope_and_multiplicity() {
    let db = Memory::new();
    run(&db, "CREATE TABLE numbers(n int)").await;
    run(&db, "INSERT INTO numbers VALUES (1),(2)").await;
    let sql = "SELECT sum(a.n+b.n) FROM (numbers a CROSS JOIN numbers b)";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Int(12)]]);
    let sql = "SELECT pair.x,pair.y FROM (numbers a JOIN numbers b ON a.n<b.n) AS pair(x,y)";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Int(1), Value::Int(2)]]);
}

#[tokio::test]
async fn numeric_branches_and_wide_sums_keep_their_type() {
    let db = Memory::new();
    let sql = "SELECT COALESCE(3,AVG(1))::integer, (CASE WHEN true THEN 1 ELSE 1.2 END)::integer, SUM(1::bigint)::integer";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Int(3), Value::Int(1), Value::Int(1)]]);
    let sql = "SELECT sum(n) FROM (VALUES (9223372036854775807::bigint),(1::bigint)) t(n)";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Str("9223372036854775808".into())]]);
}
