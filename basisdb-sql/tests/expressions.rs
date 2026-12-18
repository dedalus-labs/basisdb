//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL expression semantics over typed rows and composite keys.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn statement(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let input = basisdb_sql::parse(sql).expect("valid SQL");
    assert_eq!(input.len(), 1);
    execute(db, &input[0]).await
}

async fn rows(db: &Memory, sql: &str) -> Vec<Vec<Value>> {
    let Output::Rows { columns, rows } = statement(db, sql).await.expect(sql) else {
        panic!("Expected a row set for {sql}");
    };
    assert!(rows.iter().all(|row| row.len() == columns.len()));
    rows
}

async fn fixture() -> Memory {
    let db = Memory::new();
    statement(&db, "CREATE TABLE files (id TEXT PRIMARY KEY, filename TEXT, category TEXT)")
        .await
        .expect("create");
    statement(&db, "INSERT INTO files VALUES ('a','scan-α.png','image'), ('b','scan-β.png','image'), ('c','scan-β.pdf','report'), ('d','notes.txt',NULL)")
        .await.expect("insert");
    db
}

/// Invariant: the sort key can order the result without leaking into the result.
/// Witness: a nullable category ordered by an unprojected identifier.
#[tokio::test]
async fn exclude_sort_keys_from_output() {
    let db = fixture().await;
    assert_eq!(rows(&db, "SELECT 1").await, vec![vec![Value::Int(1)]]);
    assert_eq!(
        rows(&db, "SELECT category FROM files ORDER BY id DESC LIMIT 2").await,
        vec![vec![Value::Null], vec![Value::Str("report".into())]]
    );
    assert_eq!(
        rows(&db, "SELECT DISTINCT category FROM files ORDER BY category").await,
        vec![
            vec![Value::Str("image".into())],
            vec![Value::Str("report".into())],
            vec![Value::Null]
        ]
    );
    assert!(statement(&db, "SELECT DISTINCT category FROM files ORDER BY id").await.is_err());
}

/// Invariant: row membership compares whole tuples.
/// Witness: a mismatched pair and a row containing NULL.
#[tokio::test]
async fn preserve_nullable_pairs_in_membership() {
    let db = fixture().await;
    let sql =
        "SELECT id FROM files WHERE (id, category) IN (('a','image'),('b','report'),('d','image'))";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Str("a".into())]]);
    assert_eq!(
        rows(&db, "SELECT (id,category) NOT IN (('d','image')) FROM files WHERE id='d'").await,
        vec![vec![Value::Null]]
    );
    assert!(
        statement(&db, "SELECT id FROM files WHERE (id,category) IN (('a','image','x'))")
            .await
            .is_err()
    );
}

/// Invariant: LIKE preserves NULLs, escapes and Unicode characters.
/// Witness: the prefix and extension both constrain the filename.
#[tokio::test]
async fn match_text_patterns_exactly() {
    let db = fixture().await;
    let sql = r#"SELECT id FROM files WHERE filename LIKE 'scan-%.png' AND COALESCE(category, '') IN ('image') ORDER BY id COLLATE "C" DESC"#;
    assert_eq!(
        rows(&db, sql).await,
        vec![vec![Value::Str("b".into())], vec![Value::Str("a".into())]]
    );
    assert_eq!(
        rows(&db, "SELECT id FROM files WHERE COALESCE(category,'') = ''").await,
        vec![vec![Value::Str("d".into())]]
    );
    let wildcards = r"SELECT 'ä2' LIKE '_2', 'a_b' LIKE 'a\_b', 'acb' LIKE 'a\_b',
                              NULL LIKE '%', 'abb' NOT LIKE 'a%b%b'";
    assert_eq!(
        rows(&db, wildcards).await,
        vec![vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
            Value::Null,
            Value::Bool(false)
        ]]
    );
    assert!(statement(&db, r#"SELECT id FROM files ORDER BY id COLLATE "other""#).await.is_err());
}

/// Invariant: the inner filter constrains the maximum.
/// Witness: a higher id in another category and an empty category.
#[tokio::test]
async fn retain_the_inner_predicate_in_scalar_subqueries() {
    let db = fixture().await;
    let sql = "SELECT id FROM files WHERE category = 'image' AND id = (SELECT MAX(id) FROM files WHERE category = 'image') ORDER BY id DESC";
    assert_eq!(rows(&db, sql).await, vec![vec![Value::Str("b".into())]]);
    let empty = "SELECT id FROM files WHERE id = (SELECT MAX(id) FROM files WHERE category='none')";
    assert_eq!(rows(&db, empty).await, Vec::<Vec<Value>>::new());
    assert!(
        statement(&db, "SELECT id FROM files WHERE id = (SELECT id FROM files)").await.is_err()
    );
    assert!(
        statement(&db, "SELECT id FROM files WHERE id = (SELECT id, category FROM files LIMIT 1)")
            .await
            .is_err()
    );
}

/// Invariant: interval arithmetic uses one clock value for a statement.
/// Witness: a zero interval and a positive interval in milliseconds.
#[tokio::test]
async fn compare_intervals_in_milliseconds() {
    let db = Memory::new();
    assert_eq!(
        rows(&db, "SELECT NOW() = NOW() - INTERVAL '0ms', NOW() > NOW() - INTERVAL '5ms'").await,
        vec![vec![Value::Bool(true), Value::Bool(true)]]
    );
    assert!(statement(&db, "SELECT NOW() - INTERVAL '9223372036854775807ms'").await.is_err());
}

/// Invariant: composite keys preserve the boundaries between text fields.
/// Witness: the same bytes split at different column boundaries.
#[tokio::test]
async fn backfill_columns_under_composite_keys() {
    let db = Memory::new();
    statement(&db, "CREATE TABLE rel (a TEXT, b TEXT, value BYTEA, PRIMARY KEY (b,a))")
        .await
        .expect("create");
    statement(&db, r"INSERT INTO rel VALUES ('bc','a','\x00ff'),('c','ab','\x'),('d','a',NULL)")
        .await
        .expect("insert");
    statement(
        &db,
        "ALTER TABLE rel ADD COLUMN rev TEXT NOT NULL DEFAULT '1.0', ADD COLUMN optional BYTEA",
    )
    .await
    .expect("alter");
    assert_eq!(
        rows(&db, "SELECT value,rev,optional FROM rel WHERE b='a' AND a='bc'").await,
        vec![vec![Value::Bytes(vec![0, 255]), Value::Str("1.0".into()), Value::Null]]
    );
    assert_eq!(
        rows(&db, "SELECT a FROM rel WHERE 'a'=b ORDER BY 1").await,
        vec![vec![Value::Str("bc".into())], vec![Value::Str("d".into())]]
    );
    let duplicate = statement(&db, "INSERT INTO rel (a,b) VALUES ('x','x'),('c','ab')")
        .await
        .expect_err("duplicate");
    assert_eq!(duplicate.sqlstate(), "23505");
    assert_eq!(rows(&db, "SELECT a FROM rel WHERE b='x'").await, Vec::<Vec<Value>>::new());
    statement(&db,r"INSERT INTO rel (a,b,value) VALUES ('c','ab',NULL) ON CONFLICT (b,a) DO UPDATE SET value='\x0123'").await.expect("upsert");
    assert_eq!(
        rows(&db, "SELECT value FROM rel WHERE b='ab'").await,
        vec![vec![Value::Bytes(vec![1, 35])]]
    );
    // A key proposed twice is refused before either action, new or existing.
    for (a, b) in [("n", "n"), ("c", "ab")] {
        let twice = format!(
            "INSERT INTO rel (a,b) VALUES ('{a}','{b}'),('{a}','{b}') \
             ON CONFLICT (b,a) DO UPDATE SET value=NULL"
        );
        assert_eq!(statement(&db, &twice).await.expect_err("twice").sqlstate(), "21000");
    }
    assert_eq!(rows(&db, "SELECT a FROM rel WHERE b='n'").await, Vec::<Vec<Value>>::new());
    assert_eq!(
        rows(&db, "SELECT value FROM rel WHERE b='ab'").await,
        vec![vec![Value::Bytes(vec![1, 35])]]
    );
}

/// Invariant: a hidden row id never merges duplicates or leaks into SELECT *.
/// Witness: two identical Unicode values survive an index build and an update.
#[tokio::test]
async fn enforce_varchar_limits_with_hidden_keys() {
    let db = Memory::new();
    statement(&db, "CREATE TABLE labels (v VARCHAR(2))").await.expect("create");
    statement(&db, "INSERT INTO labels VALUES ('αβ'), ('αβ ')").await.expect("insert");
    statement(&db, "CREATE INDEX labels_v ON labels(v)").await.expect("index");
    let err = statement(&db, "UPDATE labels SET v='abc'").await.expect_err("length");
    assert_eq!(err.sqlstate(), "22001");
    assert_eq!(rows(&db, "SELECT * FROM labels").await, vec![vec![Value::Str("αβ".into())]; 2]);
    statement(&db, "UPDATE labels SET v='ok'").await.expect("update");
    statement(&db, "DELETE FROM labels").await.expect("delete");
    assert_eq!(rows(&db, "SELECT * FROM labels").await, Vec::<Vec<Value>>::new());
}

/// Invariant: an unknown bound does not override a decisive false.
#[tokio::test]
async fn preserve_unknown_for_null_bounds() {
    assert_eq!(
        rows(&Memory::new(), "SELECT ABS(-3), 2 BETWEEN NULL AND 1, 2 NOT BETWEEN 1 AND NULL")
            .await,
        vec![vec![Value::Int(3), Value::Bool(false), Value::Null]]
    );
}

/// A standalone plan binds all projections at the same instant.
#[test]
fn bind_one_timestamp_per_statement() {
    use basisdb_sql::catalog::TableSchema;
    use basisdb_sql::logical::Command;

    let sql = "SELECT now() AS a, now() AS b FROM events";
    let ast = basisdb_sql::parse(sql).expect("valid projection");
    let cmd = basisdb_sql::bind(&ast[0], &|_| Some(TableSchema::Documents)).expect("bind");
    let Command::Query(plan) = cmd else {
        panic!("expected a query");
    };
    assert_eq!(plan.columns()[0].1, plan.columns()[1].1);
}
