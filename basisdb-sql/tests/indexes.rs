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
    snapshot
        .scan(&(std::ops::Bound::Included(start), std::ops::Bound::Excluded(end)), 100)
        .expect("read index entries")
        .kvs
        .len()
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

/// Records the size of each commit it forwards.
struct Counting {
    db: Memory,
    last: std::sync::Mutex<(usize, usize)>,
}

impl Kv for Counting {
    async fn snapshot(&self) -> Result<basisdb_sql::kv::Pinned, basisdb_sql::kv::KvError> {
        self.db.snapshot().await
    }

    async fn commit(
        &self,
        batch: basisdb_sql::kv::WriteBatch,
    ) -> Result<bool, basisdb_sql::kv::KvError> {
        let txn = batch.into_txn();
        *self.last.lock().expect("unpoisoned") = (txn.compares.len(), txn.success.len());
        self.db.commit(txn.try_into()?).await
    }
}

impl basisdb_sql::serve::Catalog for Counting {
    async fn tables(
        &self,
    ) -> Result<std::collections::BTreeSet<String>, basisdb_sql::serve::CatalogError> {
        self.db.tables().await
    }

    async fn scan(
        &self,
        table: &str,
    ) -> Result<Vec<basisdb_columnar::segment::Segment>, basisdb_sql::serve::CatalogError> {
        self.db.scan(table).await
    }
}

/// An index build guards the same four catalog keys and two ranges over
/// zero or 1,000 rows, while each row still gets its own index entry.
#[tokio::test]
async fn invariant_index_build_guards_are_independent_of_row_count() {
    let db = Counting { db: Memory::new(), last: std::sync::Mutex::new((0, 0)) };
    let mut statements = vec![
        "CREATE TABLE empty_rows (id INT PRIMARY KEY, k INT, u INT)".to_owned(),
        "CREATE TABLE wide (id INT PRIMARY KEY, k INT, u INT)".to_owned(),
    ];
    for chunk in 0..10 {
        let values: Vec<_> =
            (0..100).map(|i| chunk * 100 + i).map(|n| format!("({n},{},{n})", n % 7)).collect();
        statements.push(format!("INSERT INTO wide VALUES {}", values.join(",")));
    }
    for sql in statements {
        for statement in basisdb_sql::parse(&sql).expect("parses SQL") {
            execute(&db, &statement).await.expect("seed");
        }
    }
    for (sql, entries) in [
        ("CREATE INDEX empty_k ON empty_rows (k)", 0),
        ("CREATE INDEX wide_k ON wide (k)", 1000),
        ("CREATE UNIQUE INDEX wide_u ON wide (u DESC)", 1000),
    ] {
        let statement = basisdb_sql::parse(sql).expect("parses SQL").remove(0);
        execute(&db, &statement).await.expect(sql);
        let (compares, ops) = *db.last.lock().expect("unpoisoned");
        assert_eq!((compares, ops), (6, entries + 1), "{sql}");
    }
    let duplicate = basisdb_sql::parse("CREATE UNIQUE INDEX wide_dup ON wide (k)")
        .expect("parses SQL")
        .remove(0);
    assert_eq!(execute(&db, &duplicate).await.expect_err("duplicate").sqlstate(), "23505");
    let insert = "INSERT INTO wide VALUES (1000, 0, 999)";
    assert_eq!(run(&db.db, insert).await.expect_err("duplicate after build").sqlstate(), "23505");
    run(&db.db, "INSERT INTO wide VALUES (1000, 0, 1000)").await.expect("only u is unique");
}
