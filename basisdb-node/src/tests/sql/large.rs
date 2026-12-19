//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The primary rows and unique index entries of one statement share one
//! revision, including when the operation exceeds the single RPC limit.

use std::sync::Arc;

use anyhow::{Result, bail};
use basisdb_mvcc::Value;
use basisdb_sql::kv::{Kv, Snapshot, keys};
use basisdb_sql::session::{Output, Tag, execute};
use tokio::sync::{Barrier, Notify};

use super::{ALL, Cluster, Racing, WAIT_LIMIT, rows, run, run_on};

const RACING_LOAD: &str =
    "INSERT INTO events SELECT n, n + 10000 FROM generate_series(1,2048) AS source(n)";
const WINNER: &str = "INSERT INTO events VALUES (9999,12048)";

async fn setup(cluster: &Cluster) -> Result<()> {
    run(cluster, &ALL, "CREATE TABLE events(id INTEGER PRIMARY KEY, code INTEGER NOT NULL)")
        .await?;
    run(cluster, &ALL, "CREATE UNIQUE INDEX by_code ON events(code)").await?;
    Ok(())
}

/// Count all modified SQL keys so a leaked index entry cannot hide behind
/// a correct primary scan. Raft may advance without touching any SQL key.
fn committed_revision(snapshot: &dyn Snapshot, before: u64) -> Result<u64> {
    let page = snapshot.scan(&keys::all(), 65_536)?;
    assert!(!page.more);
    let mut writes = page.kvs.iter().filter(|kv| kv.mod_revision > before);
    let Some(first) = writes.next() else { bail!("no bulk writes were visible") };
    let revision = first.mod_revision;
    let mut count = 1;
    let mut key_bytes = first.key.len();
    for entry in writes {
        assert_eq!(entry.mod_revision, revision);
        count += 1;
        key_bytes += entry.key.len();
    }
    assert_eq!(count, 5 * 10_000);
    // Postcard includes every key verbatim. The keys alone exceed the
    // previous 1.5 MiB command budget, before values and read comparisons.
    assert!(key_bytes > 1536 * 1024, "only {key_bytes} bytes of write keys");
    Ok(revision)
}

/// An older pin must remain empty. A replacement leader must expose every
/// row and index key at the same revision as the original commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_indexed_bulk_insert_survives_leader_loss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_local(dir.path(), &[]).await?;
    for sql in [
        "CREATE TABLE events(id INTEGER PRIMARY KEY, code INTEGER, zone INTEGER, bucket INTEGER, position INTEGER)",
        "CREATE UNIQUE INDEX events_by_code ON events(code)",
        "CREATE INDEX events_by_zone ON events(zone)",
        "CREATE INDEX events_by_bucket ON events(bucket)",
        "CREATE INDEX events_by_position ON events(position DESC)",
    ] {
        run(&cluster, &ALL, sql).await?;
    }
    let leader = cluster.group(&ALL).leader().await?;
    let before = cluster.apis[leader].snapshot().await?;
    let sql = "INSERT INTO events SELECT n, n + 10000, n / 100, n / 50, 10001 - n
             FROM generate_series(1,10000) AS source(n)";
    let output = run(&cluster, &ALL, sql).await?;
    assert_eq!(output, Output::Affected { tag: Tag::Insert, rows: 10_000 });
    assert_eq!(before.scan(&keys::rows("events"), 1)?.kvs.len(), 0);
    let version = before.version();
    let leader = cluster.group(&ALL).leader().await?;
    let after = cluster.apis[leader].snapshot().await?;
    let revision = committed_revision(&*after, version)?;
    drop((before, after));

    cluster.kill(leader);
    let survivors: Vec<_> = ALL.into_iter().filter(|&node| node != leader).collect();
    let replacement = cluster.group(&survivors).leader().await?;
    let restored = cluster.apis[replacement].snapshot().await?;
    assert_eq!(committed_revision(&*restored, version)?, revision);
    let query = "SELECT id, code, zone, bucket, position FROM events ORDER BY id";
    let all = rows(run(&cluster, &survivors, query).await?)?;
    assert_eq!(all.len(), 10_000);
    for (id, row) in (1..=10_000).zip(all) {
        assert_eq!(row, [id, id + 10_000, id / 100, id / 50, 10_001 - id].map(Value::Int));
    }
    let lookup = "SELECT id FROM events WHERE code IN (10001,18192,20000) ORDER BY id";
    assert_eq!(
        rows(run(&cluster, &survivors, lookup).await?)?,
        [[Value::Int(1)], [Value::Int(8192)], [Value::Int(10_000)]]
    );
    for lookup in [
        "SELECT id FROM events WHERE zone=100",
        "SELECT id FROM events WHERE bucket=200",
        "SELECT id FROM events WHERE position=1",
    ] {
        assert_eq!(rows(run(&cluster, &survivors, lookup).await?)?, [[Value::Int(10_000)]]);
    }
    Ok(())
}

/// Each row fits individually. The statement contains nine MiB of text
/// before key and envelope bytes, exceeding the replicated batch budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_oversized_statement_leaves_no_prefix() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_local(dir.path(), &[]).await?;
    run(&cluster, &ALL, "CREATE TABLE archive(id INTEGER PRIMARY KEY, body TEXT)").await?;
    let body = "x".repeat(18 * 1024);
    run(&cluster, &ALL, &format!("INSERT INTO archive VALUES(0, '{body}')")).await?;
    let leader = cluster.group(&ALL).leader().await?;
    let before = cluster.apis[leader].snapshot().await?;
    let sql =
        format!("INSERT INTO archive SELECT n, '{body}' FROM generate_series(1,512) AS source(n)");
    let Err(error) = run_on(&cluster, leader, &sql).await? else {
        bail!("oversized statement unexpectedly committed");
    };
    assert_eq!(error.sqlstate(), "54000", "{error}");
    let after = cluster.apis[leader].snapshot().await?;
    let keys = keys::all();
    let prior = before.scan(&keys, 1024)?;
    let current = after.scan(&keys, 1024)?;
    assert_eq!(prior.kvs.len(), current.kvs.len());
    assert_eq!(prior, current);
    let query = "SELECT id,body FROM archive";
    assert_eq!(rows(run(&cluster, &ALL, query).await?)?, [[Value::Int(0), Value::Str(body)]]);
    Ok(())
}

/// The small writer takes the last unique key in the large writer's source
/// after both statements pin the same snapshot. The stale load must conflict.
/// A fresh load must see the duplicate instead. Neither can publish a prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_late_unique_conflict_aborts_every_bulk_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_local(dir.path(), &[]).await?;
    setup(&cluster).await?;
    let leader = cluster.group(&ALL).leader().await?;
    let api = cluster.apis[leader].clone();
    let before = api.snapshot().await?;
    let snapshots = Arc::new(Barrier::new(2));
    let done = Arc::new(Notify::new());
    let winner = Racing {
        api: api.clone(),
        snapshots: snapshots.clone(),
        after: None,
        committed: Some(done.clone()),
    };
    let bulk = Racing { api: api.clone(), snapshots, after: Some(done), committed: None };
    let small = basisdb_sql::parse(WINNER)?;
    let large = basisdb_sql::parse(RACING_LOAD)?;
    let race = async { tokio::join!(execute(&winner, &small[0]), execute(&bulk, &large[0])) };
    let (committed, stale) = tokio::time::timeout(WAIT_LIMIT, race).await?;
    assert_eq!(committed?, Output::Affected { tag: Tag::Insert, rows: 1 });
    let Err(conflict) = stale else { bail!("the stale load committed") };
    assert_eq!(conflict.sqlstate(), "40001", "{conflict}");
    let Err(unique) = run_on(&cluster, leader, RACING_LOAD).await? else {
        bail!("the fresh load overwrote a unique key");
    };
    assert_eq!(unique.sqlstate(), "23505", "{unique}");

    let after = api.snapshot().await?;
    let page = after.scan(&keys::all(), 8192)?;
    assert!(!page.more);
    assert_eq!(page.kvs.iter().filter(|kv| kv.mod_revision > before.version()).count(), 2);
    let check = "SELECT id, code FROM events";
    assert_eq!(rows(run(&cluster, &ALL, check).await?)?, [[Value::Int(9999), Value::Int(12048)]]);
    run(&cluster, &ALL, "INSERT INTO events VALUES (1,10001)").await?;
    Ok(())
}
