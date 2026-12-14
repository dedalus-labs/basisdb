//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL indexes share the row transaction, including a build over populated rows.
#![allow(clippy::expect_used)]

use basisdb_sql::kv::{Kv, Memory};
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::execute;

async fn run(db: &Memory, sql: &str) -> Result<(), ServeError> {
    for statement in basisdb_sql::parse(sql).expect("parses SQL") {
        execute(db, &statement).await?;
    }
    Ok(())
}

async fn entries(db: &Memory, index: &str) -> usize {
    let snapshot = db.snapshot().await.expect("snapshot");
    let start = format!("sql/x/{index}\0").into_bytes();
    let end = format!("sql/x/{index}\x01").into_bytes();
    snapshot.scan(&(start..end), 100).kvs.len()
}

#[tokio::test]
async fn maintain_partial_indexes_from_creation() {
    let db = Memory::new();
    run(
        &db,
        "CREATE TABLE products (id INT PRIMARY KEY, obj TEXT, kind TEXT);
        INSERT INTO products VALUES (1, 'blue', 'active'), (2, 'blue', 'retired');
        CREATE INDEX CONCURRENTLY IF NOT EXISTS active_products ON products (obj COLLATE \"C\", kind)
            WHERE kind = 'active';
        CREATE INDEX IF NOT EXISTS active_products ON products (id);",
    )
    .await
    .expect("build");
    assert_eq!(entries(&db, "active_products").await, 1);
    run(&db, "UPDATE products SET kind = 'active' WHERE id = 2").await.expect("enters");
    assert_eq!(entries(&db, "active_products").await, 2);
    run(
        &db,
        "DELETE FROM products WHERE id = 1;
        UPDATE products SET kind = 'retired' WHERE id = 2",
    )
    .await
    .expect("leaves");
    assert_eq!(entries(&db, "active_products").await, 0);
    run(
        &db,
        "INSERT INTO products VALUES (3, 'red', 'active');
        DROP /* test */ INDEX CONCURRENTLY IF EXISTS active_products;
        DROP INDEX IF EXISTS active_products",
    )
    .await
    .expect("drop");
    assert_eq!(entries(&db, "active_products").await, 0);
}

#[tokio::test]
async fn enforce_unique_indexes_atomically() {
    let db = Memory::new();
    run(
        &db,
        "CREATE TABLE items (id INT PRIMARY KEY, label TEXT);
        INSERT INTO items VALUES (1,'red'),(2,'red')",
    )
    .await
    .expect("seed");
    let index = "CREATE UNIQUE INDEX labels ON items (label)";
    assert_eq!(run(&db, index).await.expect_err("duplicate at build").sqlstate(), "23505");
    assert_eq!(entries(&db, "labels").await, 0);
    run(&db, "DELETE FROM items WHERE id = 2").await.expect("remove duplicate");
    run(&db, index).await.expect("build");
    for statement in
        ["INSERT INTO items VALUES (2,'red')", "INSERT INTO items VALUES (2,'blue'),(3,'blue')"]
    {
        assert_eq!(run(&db, statement).await.expect_err("duplicate").sqlstate(), "23505");
    }
    run(&db, "INSERT INTO items VALUES (4, 'blue')").await.expect("rollback left no key");
    let duplicate =
        run(&db, "UPDATE items SET label = 'red' WHERE id = 4").await.expect_err("duplicate");
    assert_eq!(duplicate.sqlstate(), "23505");
    run(
        &db,
        "UPDATE items SET label = 'green' WHERE id = 4;
        INSERT INTO items VALUES (2,'blue'),(3,NULL),(5,NULL)",
    )
    .await
    .expect("new keys");
    assert_eq!(entries(&db, "labels").await, 5);
    run(&db, "DROP TABLE items").await.expect("drop table");
    assert_eq!(entries(&db, "labels").await, 0);
    run(
        &db,
        "CREATE TABLE items (id INT PRIMARY KEY);
        CREATE UNIQUE INDEX labels ON items (id)",
    )
    .await
    .expect("reuse name");
}

#[tokio::test]
async fn serialize_index_creation_with_writes() {
    let db = Memory::racing();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, label TEXT)").await.expect("seed");
    let create = "CREATE UNIQUE INDEX idx ON t (label)";
    let write = "INSERT INTO t VALUES (1, 'x')";
    let (build, insert) = tokio::join!(run(&db, create), run(&db, write));
    for (result, sql) in [(build, create), (insert, write)] {
        if let Err(e) = result {
            assert_eq!(e.sqlstate(), "40001");
            run(&db, sql).await.expect("retry conflicted statement");
        }
    }
    assert_eq!(entries(&db, "idx").await, 1);
    let duplicate = run(&db, "INSERT INTO t VALUES (2,'x')").await.expect_err("unique");
    assert_eq!(duplicate.sqlstate(), "23505");
}

#[tokio::test]
async fn reject_unsupported_indexes_before_publication() {
    let db = Memory::new();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, label TEXT)").await.expect("table");
    for sql in [
        "CREATE INDEX idx ON t (missing)",
        "CREATE INDEX idx ON t (label DESC NULLS LAST)",
        "CREATE INDEX idx ON t (label COLLATE other)",
        "CREATE INDEX idx ON t (id COLLATE \"C\")",
        "CREATE INDEX idx ON t (label) WHERE id > 1",
    ] {
        run(&db, sql).await.expect_err("unsupported index");
    }
    run(&db, "CREATE INDEX idx ON t (label); CREATE INDEX \"concurrently\" ON t (id)")
        .await
        .expect("no leaked metadata");
    run(&db, "DROP INDEX \"concurrently\"").await.expect("quoted identifier");
    let repeated = run(&db, "CREATE INDEX idx ON t (label)").await.expect_err("duplicate name");
    assert_eq!(repeated.sqlstate(), "42P07");
}

#[tokio::test]
async fn preserve_composite_keys_on_reverse_lookup() {
    let db = Memory::new();
    run(&db, "CREATE TABLE stock (org TEXT, sku TEXT, bin_id TEXT, PRIMARY KEY (org, sku, bin_id));
         CREATE INDEX by_sku ON stock (sku, org COLLATE \"C\");
         INSERT INTO stock VALUES ('north','one','left'),('north','one','right'),('north','two','right')").await.expect("create reverse lookup");
    assert_eq!(entries(&db, "by_sku").await, 3);
    run(&db, "DELETE FROM stock WHERE org='north' AND sku='one' AND bin_id='left'")
        .await
        .expect("delete one row");
    assert_eq!(entries(&db, "by_sku").await, 2);
}

#[tokio::test]
async fn recheck_unique_keys_on_predicate_change() {
    let db = Memory::new();
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, label TEXT, status TEXT);
        CREATE UNIQUE INDEX live ON t(label) WHERE status='live';
        INSERT INTO t VALUES (1,'taken','live'),(2,'taken','gone')",
    )
    .await
    .expect("one live");
    let reactivate = "UPDATE t SET status='live' WHERE id=2";
    assert_eq!(run(&db, reactivate).await.expect_err("still taken").sqlstate(), "23505");
    run(&db, "UPDATE t SET status='gone' WHERE id=1").await.expect("free key");
    run(&db, reactivate).await.expect("reuse key");
    assert_eq!(entries(&db, "live").await, 1);
}
