//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Physical access checks. The same typed logical plan
//! runs over the pruned and full input. Count passing rows separately
//! from candidates so a correct but unbounded plan is visible.
#![allow(clippy::expect_used, clippy::panic, clippy::print_stdout)]
use crate::catalog::TableSchema;
use crate::kv::{Kv, Memory};
use crate::logical::Command;
use crate::session::{self, Output};
use crate::write::{Batch, Plan};

async fn execute(db: &Memory, sql: &str) -> Output {
    let statements = crate::parse(sql).expect("parse");
    assert_eq!(statements.len(), 1);
    session::execute(db, &statements[0]).await.expect("execute")
}

/// Invariant: a point, prefix or secondary lookup must
/// return the same observable rows as a full scan. The cost gate in this
/// synthetic fixture is one candidate per result for each indexed equality.
#[tokio::test]
async fn bound_index_candidates() {
    let db = Memory::new();
    execute(&db,"CREATE TABLE events (store TEXT NOT NULL, batch_id TEXT NOT NULL, kind TEXT NOT NULL, event_id TEXT NOT NULL, PRIMARY KEY(store,batch_id,kind,event_id))").await;
    execute(&db, "CREATE INDEX by_event_id ON events (store,event_id)").await;
    let mut start = 0usize;
    for n in [256, 2048, 16384] {
        for chunk in (start..n).step_by(128) {
            let values = (chunk..chunk + 128)
                .map(|i| format!("('s','m{:05}','sale','u{i:05}')", i / 4))
                .collect::<Vec<_>>()
                .join(",");
            execute(&db, &format!("INSERT INTO events VALUES {values}")).await;
        }
        start = n;
        for (name, sql, expected) in [
            (
                "point",
                "SELECT batch_id FROM events WHERE store='s' AND batch_id='m00010' AND kind='sale' AND event_id='u00042'",
                1,
            ),
            (
                "prefix",
                "SELECT event_id FROM events WHERE store='s' AND batch_id='m00010' ORDER BY event_id",
                4,
            ),
            ("reverse", "SELECT batch_id FROM events WHERE store='s' AND event_id='u00042'", 1),
            (
                "batch",
                "SELECT event_id FROM events WHERE store='s' AND (batch_id, kind, event_id) IN (('m00010','sale','u00042'),('m00020','sale','u00081')) ORDER BY event_id",
                2,
            ),
        ] {
            let count = compare(&db, sql, expected, expected).await;
            println!("rows={n} query={name} candidates={count}");
        }
    }
}

/// Run the exact same logical expression on the pruned and unpruned inputs.
/// Check physical work separately. An index that is updated but never read
/// would pass the result checks and fail the budget.
async fn compare(db: &Memory, sql: &str, max_candidates: usize, expected: usize) -> usize {
    let pin = db.snapshot().await.expect("snapshot");
    let mut batch = Batch::default();
    let mut plan = Plan::new(pin.as_ref(), &mut batch, false);
    let desc = plan.require_table("events").expect("events schema");
    let lookup = |key: &str| (key == "events").then(|| TableSchema::Rows(desc.clone()));
    let ast = crate::parse(sql).expect("parse");
    let Command::Query(logical) = crate::bind(&ast[0], &lookup).expect("bind") else {
        panic!("expected a query")
    };
    let mut scan = |filter| {
        let input = plan.read(&desc, filter).expect("physical read");
        let count = input.len();
        let result = crate::rows::run(&logical, input.into_iter().map(|(_, row)| row).collect())
            .expect("evaluate");
        (count, result)
    };
    let (count, result) = scan(logical.scan_filter());
    assert_eq!(result, scan(None).1, "index changed {sql}");
    assert_eq!(result.len(), expected, "wrong cardinality for {sql}");
    let Output::Rows { rows, .. } = execute(db, sql).await else { panic!("expected rows") };
    assert_eq!(result, rows, "session changed {sql}");
    assert!(count <= max_candidates, "{sql} inspected {count} rows, budget {max_candidates}");
    count
}

/// Invariant: only a predicate that implies the partial condition may
/// select the index. NULLs and unindexed disjunctions cannot disappear.
#[tokio::test]
async fn check_nullable_partial_paths() {
    let db = Memory::new();
    for stmt in [
        "CREATE TABLE events (org TEXT, id BIGINT, event_id TEXT, n BIGINT, kind TEXT, PRIMARY KEY(id,org))",
        "INSERT INTO events VALUES ('a',1,'x',-1,'sale'),('a',2,'x',0,'refund'),('b',2,'x',NULL,'sale'),('a',4,NULL,NULL,'sale'),('a',5,'z',9223372036854775807,'sale')",
        "CREATE INDEX partial ON events(event_id,org) WHERE kind='sale'",
        "CREATE UNIQUE INDEX by_number ON events(n)",
    ] {
        execute(&db, stmt).await;
    }
    for (pred, budget, expected) in [
        ("event_id='x' AND kind='sale'", 2, 2),
        ("event_id='x' AND org='a' AND kind='sale'", 1, 1),
        ("event_id='x'", 5, 3),
        ("event_id='x' AND (kind='refund' OR kind='sale')", 5, 3),
        ("event_id='x' OR n IS NULL", 5, 4),
        ("n IS NULL", 2, 2),
        ("n IS NULL OR n=-1", 3, 3),
        ("n IN (0,0,-1,NULL)", 2, 2),
        ("n >= -1 AND 0 >= n", 2, 2),
        ("n > 0", 1, 1),
        ("n > 0 AND n < 0", 0, 0),
        ("n BETWEEN -1 AND 0", 2, 2),
        ("n <= 9223372036854775807", 3, 3),
        ("event_id IS NULL AND kind='sale'", 1, 1),
        ("n=-1 AND kind='refund'", 1, 0),
        ("id IN (1,2) AND org='a'", 2, 2),
    ] {
        compare(
            &db,
            &format!("SELECT * FROM events WHERE {pred} ORDER BY id,org"),
            budget,
            expected,
        )
        .await;
    }
    execute(&db, "UPDATE events SET event_id='y' WHERE n=-1").await;
    compare(&db, "SELECT * FROM events WHERE event_id='y' AND kind='sale'", 1, 1).await;
    execute(&db, "DELETE FROM events WHERE event_id='y' AND kind='sale'").await;
    compare(&db, "SELECT * FROM events WHERE n=-1", 0, 0).await;
}

/// Invariant: a hidden row id distinguishes equal nonunique index entries.
#[tokio::test]
async fn retain_duplicates_with_hidden_keys() {
    let db = Memory::new();
    execute(&db, "CREATE TABLE events (event_id TEXT, n BIGINT)").await;
    execute(&db, "CREATE INDEX event_ids ON events(event_id)").await;
    execute(&db, "INSERT INTO events VALUES ('x',1),('x',1),('y',2)").await;
    compare(&db, "SELECT * FROM events WHERE event_id='x'", 2, 2).await;
    execute(&db, "DELETE FROM events WHERE event_id='x'").await;
    compare(&db, "SELECT * FROM events WHERE event_id='x'", 0, 0).await;
}

/// Invariant: the rows with a true, false or unknown predicate partition
/// the input multiset. Exercise a real secondary index, including NULL keys.
#[tokio::test]
async fn partition_by_truth_value() {
    let db = Memory::new();
    execute(&db, "CREATE TABLE events (id INT PRIMARY KEY, score INT)").await;
    execute(&db, "CREATE INDEX score_idx ON events(score)").await;
    let data = (0..64)
        .map(|i| {
            let score = if i % 4 == 0 { "NULL".to_owned() } else { (i % 11 - 5).to_string() };
            format!("({i},{score})")
        })
        .collect::<Vec<_>>()
        .join(",");
    execute(&db, &format!("INSERT INTO events VALUES {data}")).await;
    let Output::Rows { rows: full, .. } = execute(&db, "SELECT id FROM events ORDER BY id").await
    else {
        panic!("expected rows")
    };
    for op in ["=", ">", "<>", "<="] {
        for limit in -6..=6 {
            let p = format!("score {op} {limit}");
            let mut observed = vec![];
            for predicate in [p.clone(), format!("NOT ({p})"), format!("({p}) IS NULL")] {
                let Output::Rows { rows, .. } =
                    execute(&db, &format!("SELECT id FROM events WHERE {predicate}")).await
                else {
                    panic!("expected rows")
                };
                observed.extend(rows);
            }
            observed.sort_unstable();
            assert_eq!(observed, full, "invalid partition for {p}");
        }
    }
}
