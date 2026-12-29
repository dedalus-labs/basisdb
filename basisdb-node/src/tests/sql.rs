//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL tables on three nodes, through the session the SQL listener runs.

mod large;

use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Result, bail};
use basisdb_columnar::segment::Segment;
use basisdb_mvcc::{Compare, CompareResult, Op, Target, Txn, Value, VersionError};
use basisdb_proto::generated::basisdb::kv::v1::CompactRequest;
use basisdb_sql::kv::{Kv, KvError, Pinned, keys};
use basisdb_sql::serve::{Catalog, CatalogError, ServeError};
use basisdb_sql::session::{Output, Tag, execute};
use tokio::sync::{Barrier, Notify};

use super::cluster::Cluster;
use super::versioned::ALL;
use super::{WAIT_LIMIT, until};
use crate::command::{KvCommand, KvEntry};
use crate::service::KvApi;
use basisdb_sql::kv::WriteBatch;

/// How often a statement follows leadership before the test gives up.
const MOVES: usize = 20;
/// The code a node that does not lead answers with, before anything is written.
const NOT_SERVING: &str = "57P03";

async fn run_on(cluster: &Cluster, node: usize, sql: &str) -> Result<Result<Output, ServeError>> {
    let statements = basisdb_sql::parse(sql)?;
    let [statement] = statements.as_slice() else { bail!("{sql} is not one statement") };
    Ok(execute(&*cluster.apis[node], statement).await)
}

/// Run `sql` on whichever of `nodes` leads, again while the answer is that it
/// does not, which wrote nothing.
async fn run(cluster: &Cluster, nodes: &[usize], sql: &str) -> Result<Output> {
    for _ in 0..MOVES {
        let leader = cluster.group(nodes).leader().await?;
        match run_on(cluster, leader, sql).await? {
            Err(error) if error.sqlstate() == NOT_SERVING => {}
            result => return Ok(result?),
        }
    }
    bail!("the leader kept moving")
}

fn rows(output: Output) -> Result<Vec<Vec<Value>>> {
    match output {
        Output::Rows { rows, .. } => Ok(rows),
        other => bail!("expected rows, got {other:?}"),
    }
}

/// Invariant: a SQL table committed through one leader reads back the same on
/// the next, and a node that does not lead refuses with `57P03` rather than
/// answer from a stale store. Witness: rows created, inserted and updated on
/// one leader, read after that leader is killed, and a follower's refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_sql_tables_survive_leader_loss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 8192).await?;
    run(&cluster, &ALL, "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT, ok BOOLEAN)").await?;
    run(&cluster, &ALL, "INSERT INTO t VALUES (1, 'a', TRUE), (2, 'b', NULL), (3, NULL, FALSE)")
        .await?;
    run(&cluster, &ALL, "UPDATE t SET name = 'z' WHERE id = 2").await?;
    let query = "SELECT id, name, ok FROM t ORDER BY id";
    let before = rows(run(&cluster, &ALL, query).await?)?;
    let expected = vec![
        vec![Value::Int(1), Value::Str("a".into()), Value::Bool(true)],
        vec![Value::Int(2), Value::Str("z".into()), Value::Null],
        vec![Value::Int(3), Value::Null, Value::Bool(false)],
    ];
    assert_eq!(expected, before);

    let leader = cluster.group(&ALL).leader().await?;
    cluster.kill(leader);
    let survivors: Vec<usize> = ALL.into_iter().filter(|node| *node != leader).collect();
    assert_eq!(before, rows(run(&cluster, &survivors, query).await?)?);

    let replacement = cluster.group(&survivors).leader().await?;
    let follower = survivors.iter().copied().find(|node| *node != replacement);
    let Some(follower) = follower else { bail!("no survivor follows") };
    let refused = run_on(&cluster, follower, query).await?;
    let Err(error) = refused else { bail!("a follower answered a SQL query: {refused:?}") };
    assert_eq!(NOT_SERVING, error.sqlstate(), "{error}");
    Ok(())
}

/// Invariant: every transaction SQL commits reaches the store as written, so
/// the compares that validate a statement's reads are the ones applied.
/// Witness: a whole-table read compare, an absent-key compare, a put and a
/// range delete, carried through write admission and the Raft command.
#[test]
fn invariant_sql_transactions_survive_admission() -> Result<()> {
    let key = b"sql/r/t\x00k".to_vec();
    let txn = Txn {
        compares: vec![
            Compare { keys: keys::rows("t"), target: Target::Mod(8), result: CompareResult::Less },
            Compare::unchanged_since(keys::rows("u"), 7),
            Compare {
                keys: keys::single(key.clone()),
                target: Target::Mod(0),
                result: CompareResult::Equal,
            },
        ],
        success: vec![
            Op::Put { key, value: Value::Bytes(b"row".to_vec()) },
            Op::DeleteRange { keys: keys::rows("u") },
        ],
        failure: Vec::new(),
    };
    let command = KvCommand::sql_write(WriteBatch::try_from(txn.clone())?);
    // History appends a tag without changing old commands or revision guards.
    assert_eq!(postcard::to_stdvec(&Target::Mod(8))?, [2, 8]);
    assert_eq!(postcard::to_stdvec(&Target::UnchangedSince(7))?, [5, 7]);
    let encoded = postcard::to_stdvec(&command)?;
    assert_eq!(&encoded[..3], &[5, 0, 0]);
    let KvCommand::Txn { txn: admitted, .. } = postcard::from_bytes(&encoded)? else {
        bail!("SQL writes must use the existing transaction command");
    };
    assert!(admitted.success.is_empty() && admitted.failure.is_empty());
    assert_eq!(txn, admitted.txn);

    let entry = KvEntry { at_ms: u64::MAX, command };
    let overhead = postcard::to_stdvec(&entry)?.len() - postcard::to_stdvec(&txn)?.len();
    assert!(basisdb_sql::kv::MAX_BATCH_BYTES + overhead <= crate::transport::MAX_COMMAND_BYTES);
    let unbounded = Txn {
        compares: vec![Compare {
            keys: (Bound::Included(b"sql/".to_vec()), Bound::Unbounded),
            target: Target::Mod(1),
            result: CompareResult::Less,
        }],
        ..txn
    };
    assert!(matches!(WriteBatch::try_from(unbounded), Err(KvError::Internal(_))));
    Ok(())
}

/// A pinned snapshot can still read after compaction, but can no longer authorize a write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuse_compacted_sql_history_at_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_runs(dir.path(), &[]).await?;
    run(&cluster, &ALL, "CREATE TABLE t (id BIGINT PRIMARY KEY)").await?;
    let api = &cluster.apis[cluster.group(&ALL).leader().await?];
    let pin = api.snapshot().await?;
    let requested = pin.version();
    run(&cluster, &ALL, "INSERT INTO t VALUES (1)").await?;
    let watermark = api.snapshot().await?.version();
    api.compact_below(CompactRequest { revision: watermark, ..Default::default() }).await?;
    let keys = keys::rows("t");
    assert_eq!(pin.scan(&keys, 1)?.kvs, Vec::new());
    let batch = WriteBatch::try_from(Txn {
        compares: vec![Compare::unchanged_since(keys.clone(), requested)],
        success: vec![Op::DeleteRange { keys }],
        failure: Vec::new(),
    })?;
    let Err(error) = api.commit(batch).await else { bail!("expected a compacted snapshot") };
    assert_eq!(error, KvError::History(VersionError::Compacted { requested, watermark }));
    assert_eq!(error.sqlstate(), "40001");
    assert_eq!(rows(run(&cluster, &ALL, "SELECT id FROM t").await?)?, [[Value::Int(1)]]);
    Ok(())
}

/// One statement's view of a node: its snapshot waits until every racing
/// statement holds one, and its commit can wait for, or announce, another's.
struct Racing {
    api: Arc<KvApi>,
    snapshots: Arc<Barrier>,
    after: Option<Arc<Notify>>,
    committed: Option<Arc<Notify>>,
}

impl Catalog for Racing {
    async fn tables(&self) -> Result<BTreeSet<String>, CatalogError> {
        self.api.tables().await
    }

    async fn scan(&self, table: &str) -> Result<Vec<Segment>, CatalogError> {
        self.api.scan(table).await
    }
}

impl Kv for Racing {
    async fn snapshot(&self) -> Result<Pinned, KvError> {
        let pin = self.api.snapshot().await;
        self.snapshots.wait().await;
        pin
    }

    async fn commit(&self, txn: WriteBatch) -> Result<bool, KvError> {
        if let Some(after) = &self.after {
            after.notified().await;
        }
        let committed = self.api.commit(txn).await;
        if let Some(done) = &self.committed {
            done.notify_one();
        }
        committed
    }
}

/// Invariant: a statement that read the whole table does not commit over a
/// row inserted after its snapshot. Witness: a full-table UPDATE and an
/// INSERT that both take their snapshot first, with the INSERT committing
/// first. Exactly one commits, and the UPDATE is refused with `40001`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_full_table_update_conflicts_with_insert() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 8192).await?;
    run(&cluster, &ALL, "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)").await?;
    run(&cluster, &ALL, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await?;
    let leader = cluster.group(&ALL).leader().await?;
    let api = cluster.apis[leader].clone();
    let (snapshots, inserted) = (Arc::new(Barrier::new(2)), Arc::new(Notify::new()));
    let insert = Racing {
        api: api.clone(),
        snapshots: snapshots.clone(),
        after: None,
        committed: Some(inserted.clone()),
    };
    let update = Racing { api, snapshots, after: Some(inserted), committed: None };
    let [insert_sql, update_sql] = ["INSERT INTO t VALUES (3, 'c')", "UPDATE t SET name = 'z'"]
        .map(|sql| basisdb_sql::parse(sql).map(|mut parsed| parsed.remove(0)));
    let (insert_sql, update_sql) = (insert_sql?, update_sql?);
    let racing =
        async { tokio::join!(execute(&insert, &insert_sql), execute(&update, &update_sql)) };
    let (inserted, updated) = tokio::time::timeout(WAIT_LIMIT, racing).await?;
    assert!(inserted.is_ok(), "{inserted:?}");
    let Err(refused) = updated else { bail!("both statements committed: {updated:?}") };
    assert_eq!("40001", refused.sqlstate(), "{refused}");
    let after = rows(run(&cluster, &ALL, "SELECT id, name FROM t ORDER BY id").await?)?;
    let names: Vec<Value> = after.into_iter().map(|row| row[1].clone()).collect();
    assert_eq!(vec![Value::Str("a".into()), Value::Str("b".into()), Value::Str("c".into())], names);
    Ok(())
}

/// An autocommit copy must conflict when its only source row disappears
/// between the snapshot and commit, even though the range is now empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_insert_select_conflicts_with_source_delete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_runs(dir.path(), &[]).await?;
    run(&cluster, &ALL, "CREATE TABLE src (id INT PRIMARY KEY)").await?;
    run(&cluster, &ALL, "CREATE TABLE dst (id INT PRIMARY KEY)").await?;
    run(&cluster, &ALL, "INSERT INTO src VALUES (1)").await?;
    let source = "SELECT id FROM src";
    let destination = "SELECT id FROM dst";
    let empty = Vec::<Vec<Value>>::new();
    assert_eq!(rows(run(&cluster, &ALL, source).await?)?, [[Value::Int(1)]]);
    assert_eq!(rows(run(&cluster, &ALL, destination).await?)?, empty);

    let snapshots = Arc::new(Barrier::new(2));
    let deleted = Arc::new(Notify::new());
    let copy = Racing {
        api: cluster.apis[cluster.group(&ALL).leader().await?].clone(),
        snapshots: snapshots.clone(),
        after: Some(deleted.clone()),
        committed: None,
    };
    let sql = "INSERT INTO dst SELECT id FROM src";
    let statement = basisdb_sql::parse(sql)?;
    let insert = async {
        let result = execute(&copy, &statement[0]).await;
        let Err(error) = result else { bail!("stale copy committed: {result:?}") };
        assert_eq!(error.sqlstate(), "40001", "{error}");
        Ok(())
    };
    let delete = async {
        snapshots.wait().await;
        let result = run(&cluster, &ALL, "DELETE FROM src WHERE id = 1").await?;
        assert_eq!(result, Output::Affected { tag: Tag::Delete, rows: 1 });
        assert_eq!(rows(run(&cluster, &ALL, source).await?)?, empty);
        assert_eq!(rows(run(&cluster, &ALL, destination).await?)?, empty);
        deleted.notify_one();
        Ok(())
    };
    tokio::time::timeout(WAIT_LIMIT, async { tokio::try_join!(insert, delete) }).await??;
    assert_eq!(rows(run(&cluster, &ALL, destination).await?)?, empty);
    assert_eq!(run(&cluster, &ALL, sql).await?, Output::Affected { tag: Tag::Insert, rows: 0 });
    Ok(())
}

/// The same store must serve every catalog read, index probe and row scan.
/// Kill the leader after a checkpoint and verify that the replacement sees
/// the grant but cannot restore one that was revoked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preserve_sql_grants_on_sorted_runs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    verify_disk_failover(Cluster::start_runs(dir.path(), &[]).await?).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_indexes_survive_failover_on_separate_disks() -> Result<()> {
    let dir = tempfile::tempdir()?;
    verify_disk_failover(Cluster::start_local(dir.path(), &[]).await?).await
}

async fn verify_disk_failover(cluster: Cluster) -> Result<()> {
    run(&cluster, &ALL, "CREATE TABLE grants (id BIGINT PRIMARY KEY, actor TEXT)").await?;
    run(&cluster, &ALL, "CREATE UNIQUE INDEX actors ON grants (actor DESC)").await?;
    for id in 1..=12 {
        run(&cluster, &ALL, &format!("INSERT INTO grants VALUES ({id}, 'user{id}')")).await?;
    }
    let voters: Vec<_> = cluster.runtimes.iter().map(AsRef::as_ref).collect();
    until(&voters, || async { Ok(voters.iter().all(|r| r.status().borrow().snapshot_index > 0)) })
        .await?;
    let leader = cluster.group(&ALL).leader().await?;
    let snapshot = cluster.apis[leader].snapshot().await?;
    run(&cluster, &ALL, "DELETE FROM grants WHERE actor='user2'").await?;
    // The earlier pin still sees the row even after the live view drops it.
    assert!(snapshot.get(&keys::row("grants", &Value::Int(2))?)?.is_some());
    let check = "SELECT id FROM grants WHERE actor IN ('user1','user2','user12') ORDER BY id";
    let expected = vec![vec![Value::Int(1)], vec![Value::Int(12)]];
    assert_eq!(rows(run(&cluster, &ALL, check).await?)?, expected);
    let leader = cluster.group(&ALL).leader().await?;
    cluster.kill(leader);
    let voters: Vec<_> = ALL.into_iter().filter(|i| *i != leader).collect();
    assert_eq!(rows(run(&cluster, &voters, check).await?)?, expected);
    assert_eq!(
        rows(run(&cluster, &voters, "SELECT count(*) FROM grants").await?)?,
        vec![vec![Value::Int(11)]]
    );
    Ok(())
}
