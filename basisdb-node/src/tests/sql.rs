//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL tables on three nodes, through the session the SQL listener runs.

use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Result, bail};
use basisdb_mvcc::{Compare, CompareResult, Op, Target, Txn, Value};
use basisdb_sql::kv::{Kv, KvError, keys};
use basisdb_sql::serve::{Catalog, ServeError};
use basisdb_sql::session::{Output, execute};
use tokio::sync::{Barrier, Notify};

use super::WAIT_LIMIT;
use super::cluster::Cluster;
use super::versioned::ALL;
use crate::read_store::ReadPin;
use crate::service::KvApi;
use crate::sql::request_of;
use crate::txn::admit;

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
pub(super) async fn run(cluster: &Cluster, nodes: &[usize], sql: &str) -> Result<Output> {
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
/// range delete, carried through the Txn request and the node's admission.
#[test]
fn invariant_sql_transactions_survive_admission() -> Result<()> {
    let key = keys::row(1, &[Value::Int(3)])?;
    let txn = Txn {
        compares: vec![
            Compare { keys: keys::rows(1), target: Target::Mod(8), result: CompareResult::Less },
            Compare {
                keys: keys::single(key.clone()),
                target: Target::Mod(0),
                result: CompareResult::Equal,
            },
        ],
        success: vec![
            Op::Put { key, value: Value::Bytes(b"row".to_vec()) },
            Op::DeleteRange { keys: keys::rows(2) },
        ],
        failure: Vec::new(),
    };
    let (admitted, _) = admit(&request_of(&txn)?)?;
    assert_eq!(txn, admitted.txn);
    let unbounded = Txn {
        compares: vec![Compare {
            keys: (Bound::Included(b"sql/".to_vec()), Bound::Unbounded),
            target: Target::Mod(1),
            result: CompareResult::Less,
        }],
        ..txn
    };
    assert!(matches!(request_of(&unbounded), Err(KvError::Internal(_))));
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

impl Catalog for Racing {}

impl Kv for Racing {
    type Snapshot = ReadPin;

    async fn snapshot(&self) -> Result<Self::Snapshot, KvError> {
        let pin = self.api.snapshot().await;
        self.snapshots.wait().await;
        pin
    }

    async fn commit(&self, txn: Txn) -> Result<bool, KvError> {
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

#[tokio::test]
async fn table_rename_keeps_the_dataset_and_recreation_gets_a_fresh_id() -> Result<()> {
    use basisdb_core::catalog;
    use basisdb_storage::Snapshot;

    async fn statement(db: &basisdb_sql::kv::Memory, input: &str) -> Result<Output> {
        let statements = basisdb_sql::parse(input)?;
        let [statement] = statements.as_slice() else { bail!("expected one statement") };
        Ok(execute(db, statement).await?)
    }
    let db = basisdb_sql::kv::Memory::new();
    statement(&db, "CREATE TABLE old_name (one BIGINT, two TEXT, PRIMARY KEY (one, two))").await?;
    statement(&db, "INSERT INTO old_name VALUES (1, 'a'), (1, 'b')").await?;
    let before = db.snapshot().await?;
    let entry = Snapshot::get(&before, &catalog::name("old_name")).await?.unwrap();
    let id = catalog::dataset_id(&entry.record.value)?;
    let desc = Snapshot::get(&before, &catalog::description(id)).await?;
    let stored = Snapshot::scan(&before, &catalog::rows(id), 10).await?;

    statement(&db, "ALTER TABLE old_name RENAME TO new_name").await?;
    let after = db.snapshot().await?;
    assert!(Snapshot::get(&after, &catalog::name("old_name")).await?.is_none());
    let renamed = Snapshot::get(&after, &catalog::name("new_name")).await?.unwrap();
    assert_eq!(entry.record.value, renamed.record.value);
    assert_eq!(desc, Snapshot::get(&after, &catalog::description(id)).await?);
    assert_eq!(stored, Snapshot::scan(&after, &catalog::rows(id), 10).await?);
    let matches =
        rows(statement(&db, "SELECT one FROM new_name WHERE one = 1 AND two = 'a'").await?)?;
    assert_eq!(matches, vec![vec![Value::Int(1)]]);

    statement(&db, "DROP TABLE new_name").await?;
    statement(&db, "CREATE TABLE new_name (one BIGINT)").await?;
    let latest = db.snapshot().await?;
    let recreated = Snapshot::get(&latest, &catalog::name("new_name")).await?.unwrap();
    assert_ne!(id, catalog::dataset_id(&recreated.record.value)?);
    assert_eq!(0, Snapshot::count(&latest, &catalog::rows(id)).await?);
    assert_eq!(2, Snapshot::count(&after, &catalog::rows(id)).await?);
    statement(&db, "INSERT INTO new_name VALUES (1), (1)").await?;
    statement(&db, "UPDATE new_name SET one = 2").await?;
    assert_eq!(
        rows(statement(&db, "SELECT one FROM new_name").await?)?,
        vec![vec![Value::Int(2)]; 2]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_mutations_cannot_change_managed_keys() -> Result<()> {
    use crate::txn::reject_managed_range;
    use basisdb_core::{catalog, keys as ordered};
    use connectrpc::ErrorCode;

    let point = ordered::single(catalog::name("table"));
    assert_eq!(reject_managed_range(&point).unwrap_err().code, ErrorCode::PermissionDenied);
    let spanning = (Bound::Included(vec![0]), Bound::Excluded(b"a".to_vec()));
    assert!(reject_managed_range(&spanning).is_err());
    assert!(reject_managed_range(&ordered::single(b"app/key".to_vec())).is_ok());
    let tenant = catalog::tenant_span();
    assert!(
        reject_managed_range(&(
            Bound::Unbounded,
            match tenant.0 {
                Bound::Included(key) => Bound::Excluded(key),
                other => other,
            }
        ))
        .is_ok()
    );

    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 8192).await?;
    run(&cluster, &ALL, "CREATE TABLE guarded (id BIGINT PRIMARY KEY)").await?;
    run(&cluster, &ALL, "INSERT INTO guarded VALUES (1)").await?;
    let uid = cluster.group(&ALL).leader().await?;
    let api = &cluster.apis[uid];
    let mut req =
        request_of(&Txn { success: vec![Op::DeleteRange { keys: spanning }], ..Txn::default() })?;
    req.failure = std::mem::take(&mut req.success);
    assert_eq!(api.txn_apply(req).await.unwrap_err().code, ErrorCode::PermissionDenied);
    assert_eq!(
        rows(run(&cluster, &ALL, "SELECT id FROM guarded").await?)?,
        vec![vec![Value::Int(1)]]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_writer_conflicts_with_table_or_column_rename() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 8192).await?;
    for (ddl, target) in [
        ("ALTER TABLE original RENAME TO moved", "moved"),
        ("ALTER TABLE original RENAME COLUMN val TO renamed_val", "original"),
    ] {
        run(&cluster, &ALL, "CREATE TABLE original (id BIGINT PRIMARY KEY, val TEXT)").await?;
        run(&cluster, &ALL, "INSERT INTO original VALUES (1, 'before')").await?;
        let leader = cluster.group(&ALL).leader().await?;
        let api = cluster.apis[leader].clone();
        let snapshots = Arc::new(Barrier::new(2));
        let renamed = Arc::new(Notify::new());
        let rename = Racing {
            api: api.clone(),
            snapshots: snapshots.clone(),
            after: None,
            committed: Some(renamed.clone()),
        };
        let update = Racing { api, snapshots, after: Some(renamed), committed: None };
        let ddl = basisdb_sql::parse(ddl)?;
        let dml = basisdb_sql::parse("UPDATE original SET val = 'stale' WHERE id = 1")?;
        let (renamed, refused) = tokio::time::timeout(WAIT_LIMIT, async {
            tokio::join!(execute(&rename, &ddl[0]), execute(&update, &dml[0]))
        })
        .await?;
        renamed?;
        assert_eq!("40001", refused.unwrap_err().sqlstate());
        let read = run(&cluster, &ALL, &format!("SELECT * FROM {target}")).await?;
        assert_eq!(rows(read)?, vec![vec![Value::Int(1), Value::Str("before".into())]]);
        run(&cluster, &ALL, &format!("DROP TABLE {target}")).await?;
    }
    Ok(())
}
