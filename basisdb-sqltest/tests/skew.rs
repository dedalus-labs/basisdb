//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Concurrent writes validate the rows and ranges they depend on.
#![allow(clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::{Login, serve};
use basisdb_sql::session::{Output, Tag, execute};
use tokio::net::TcpListener;
use tokio_postgres::{Config, NoTls};

async fn run(db: &Memory, sql: &str) -> Result<Output, String> {
    let statements = basisdb_sql::parse(sql).expect("the statement parses");
    execute(db, &statements[0]).await.map_err(|e| e.sqlstate().to_owned())
}

async fn counts(db: &Memory) -> Vec<i64> {
    let Ok(Output::Rows { rows, .. }) = run(db, "SELECT id, n FROM t ORDER BY id").await else {
        panic!("the table reads");
    };
    rows.into_iter()
        .map(|row| match row[..] {
            [_, Value::Int(n)] => n,
            _ => panic!("n is an integer"),
        })
        .collect()
}

/// Runs A and B from one snapshot, then the loser again, and returns the
/// counts after the winner and after both.
async fn race(scope: &str) -> (Vec<i64>, Vec<i64>) {
    let db = Memory::racing();
    run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL, n BIGINT NOT NULL)")
        .await
        .expect("create");
    run(&db, "INSERT INTO t VALUES (1, 0, 1, 0), (2, 1, 0, 0)").await.expect("insert");

    let a = format!("UPDATE t SET b = 1, n = n + 1 WHERE {scope}a = 1");
    let b = format!("UPDATE t SET a = 1, n = n + 10 WHERE {scope}b = 1");
    let (ra, rb) = tokio::join!(run(&db, &a), run(&db, &b));
    let loser = match (&ra, &rb) {
        (Ok(_), Err(code)) if code == "40001" => &b,
        (Err(code), Ok(_)) if code == "40001" => &a,
        other => panic!("exactly one update must conflict, got {other:?}"),
    };

    let winner_only = counts(&db).await;
    run(&db, loser).await.expect("the retried update commits");
    (winner_only, counts(&db).await)
}

/// Invariant: concurrent updates are serializable even when each one's
/// filter reads a row only the other writes, so the result is A then B or
/// B then A, never both from one snapshot.
/// Witness: A and B take one snapshot and reach their commits together.
/// Rows (1, a=0, b=1) and (2, a=1, b=0): A sets b on rows where a = 1 and B
/// sets a on rows where b = 1. Serial orders give n = (10, 11) or (11, 1).
async fn check_serializable(scope: &str) {
    let (winner, both) = race(scope).await;
    match (winner.as_slice(), both.as_slice()) {
        ([0, 1], [10, 11]) | ([10, 0], [11, 1]) => {}
        other => panic!("not a serial order: {other:?}"),
    }
}

#[tokio::test]
async fn scanned_rows_are_validated() {
    check_serializable("").await;
}

#[tokio::test]
async fn pinned_rows_are_validated() {
    check_serializable("id IN (1, 2) AND ").await;
}

async fn two_rows() -> Memory {
    let db = Memory::racing();
    run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)").await.expect("create");
    run(&db, "INSERT INTO t VALUES (1, 1), (2, 2)").await.expect("insert");
    db
}

/// The second future commits first, deleting a row the scan rejected.
async fn race_unmatched_delete(sql: &str, tag: Tag, expected: &[i64]) {
    let db = two_rows().await;
    let (changed, deleted) = tokio::join!(run(&db, sql), run(&db, "DELETE FROM t WHERE id = 1"));
    assert_eq!(deleted, Ok(Output::Affected { tag: Tag::Delete, rows: 1 }));
    assert_eq!(changed, Ok(Output::Affected { tag, rows: 1 }));
    assert_eq!(counts(&db).await, expected);
}

#[tokio::test]
async fn invariant_update_commits_after_unmatched_delete() {
    race_unmatched_delete("UPDATE t SET n = 3 WHERE n = 2", Tag::Update, &[3]).await;
}

#[tokio::test]
async fn invariant_delete_commits_after_unmatched_delete() {
    race_unmatched_delete("DELETE FROM t WHERE n = 2", Tag::Delete, &[]).await;
}

#[tokio::test]
async fn invariant_primary_scan_ignores_unmatched_delete() {
    race_unmatched_delete("DELETE FROM t WHERE id > 0 AND n = 2", Tag::Delete, &[]).await;
}

/// Both rows pass the index bounds even though the residual predicate rejects row 1.
#[tokio::test]
async fn invariant_secondary_scan_validates_each_candidate() {
    let db = two_rows().await;
    run(&db, "CREATE INDEX by_n ON t (n)").await.expect("index");
    let scan = run(&db, "DELETE FROM t WHERE n > 0 AND id <> 1");
    let (changed, deleted) = tokio::join!(scan, run(&db, "DELETE FROM t WHERE id = 1"));
    assert_eq!(deleted, Ok(Output::Affected { tag: Tag::Delete, rows: 1 }));
    assert_eq!(changed.err().as_deref(), Some("40001"));
    assert_eq!(counts(&db).await, [2]);
}

/// An explicit transaction validates the entire scan even when only row 2 matched.
#[tokio::test]
async fn invariant_transaction_validates_range() -> Result<(), Box<dyn std::error::Error>> {
    let db = Arc::new(two_rows().await);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = Config::new();
    config.host("127.0.0.1").port(listener.local_addr()?.port()).user("tester");
    tokio::spawn(serve(listener, Arc::clone(&db), Login::Trust));
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);

    client.batch_execute("BEGIN; UPDATE t SET n = 3 WHERE n = 2").await?;
    run(&db, "DELETE FROM t WHERE id = 1").await.expect("delete");
    let error = client.batch_execute("COMMIT").await.expect_err("the scanned range changed");
    assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE));
    assert_eq!(counts(&db).await, [2]);
    Ok(())
}

/// Invariant: an update that scanned a row never brings it back after a
/// concurrent delete commits first.
/// Witness: A scans and increments every row while B deletes row 1 from the
/// same snapshot. Either serial order leaves only row 2. The range compare
/// cannot see a deleted key, so only the written key's own compare catches it.
#[tokio::test]
async fn deleted_rows_stay_deleted() {
    let db = Memory::racing();
    run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL, n BIGINT NOT NULL)")
        .await
        .expect("create");
    run(&db, "INSERT INTO t VALUES (1, 0, 0, 0), (2, 0, 0, 0)").await.expect("insert");

    // The racing store lets the later future's commit land first, so the delete wins.
    let update = run(&db, "UPDATE t SET n = n + 1 WHERE a >= 0");
    let delete = run(&db, "DELETE FROM t WHERE id = 1");
    let (updated, deleted) = tokio::join!(update, delete);
    assert!(deleted.is_ok(), "the delete commits first: {deleted:?}");
    assert_eq!(updated.err().as_deref(), Some("40001"), "the update read row 1 before the delete");
    run(&db, "UPDATE t SET n = n + 1 WHERE a >= 0").await.expect("the retried update commits");
    assert_eq!(counts(&db).await, vec![1], "row 1 stays deleted");
}
