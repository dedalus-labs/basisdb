//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use anyhow::{Result, bail};
use basisdb_core::catalog;
use basisdb_mvcc::Value;
use basisdb_sql::kv::Kv;
use basisdb_sql::parse;
use basisdb_sql::serve::Catalog;
use basisdb_sql::session::{Output, execute};
use basisdb_storage::Snapshot;

use super::cluster::Cluster;
use super::sql::run;
use super::{request, until, wait_for_cluster_leader};
use crate::ingest::MAX_INGEST_BYTES;
use crate::range::RangeId;

/// Documents whose shape drifts: a number becomes a string, an object, an
/// array and a null, and a new field appears.
const DRIFTING: &str =
    "{\"i\":\"a\"}\n{\"i\":{\"n\":1}}\n{\"i\":[1,2]}\n{\"j\":true}\n{\"i\":null}\n";
const NUMBERED_ROWS: usize = 2_048;
const ROWS: usize = NUMBERED_ROWS + 5;

/// Verify the authoritative rows on the leader, a follower, and a snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_ingested_rows_replicate_and_survive_snapshots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 1).await?;
    let all = [0, 1, 2];
    let client_id = register_session(&cluster, &all).await?;

    // Small requests keep each entry quick to replicate in a debug build.
    let numbered: Vec<String> = (0..NUMBERED_ROWS).map(|i| format!("{{\"i\":{i}}}\n")).collect();
    let mut bodies: Vec<String> =
        numbered.chunks(NUMBERED_ROWS / 8).map(<[String]>::concat).collect();
    bodies.push(DRIFTING.to_owned());
    for (sequence, body) in (1..).zip(&bodies) {
        let path = ingest_path(client_id, sequence);
        let (_, status, reply) = deliver(&cluster, &all, "POST", &path, body).await?;
        assert_eq!(200, status, "{reply}");
        assert!(reply.contains(&format!("\"rows\":{}", body.lines().count())), "{reply}");
    }
    for (table, body, message) in [
        ("docs", "{}\n[1]\n", "Line 2 is a JSON value but not an object."),
        ("Docs", "{}\n", "must match ^[a-z][a-z0-9_]{0,62}$"),
        ("docs", &"\n".repeat(MAX_INGEST_BYTES + 1), "1 MiB"),
    ] {
        let path = format!("/v1/tables/{table}/ingest?client_id={client_id}&sequence=1");
        let (status, reply) = request(cluster.configs[0].client_addr, "POST", &path, body)?;
        assert_eq!(400, status, "{reply}");
        assert!(reply.contains(message), "{reply}");
    }
    let (leader, status, reply) = deliver(&cluster, &all, "GET", COUNT, "").await?;
    assert_eq!((200, format!("{{\"rows\":{ROWS}}}")), (status, reply));
    assert_eq!(ROWS, sql_count(&*cluster.apis[leader], "docs").await?);
    let missing = parse("SELECT count(*) FROM missing")?;
    assert_eq!("42P01", execute(&*cluster.apis[leader], &missing[0]).await.unwrap_err().sqlstate());

    let follower = (0..3).find(|node| *node != leader).unwrap_or_default();
    cluster.runtimes[leader].read_index().await?;
    until(&[&cluster.runtimes[follower]], || async {
        Ok(stored_rows(&*cluster.apis[follower].table_range().state.read().await).await? == ROWS)
    })
    .await?;
    cluster.kill(leader);
    let survivors = (0..3).filter(|node| *node != leader).collect::<Vec<_>>();
    let (_, status, reply) = deliver(&cluster, &survivors, "GET", COUNT, "").await?;
    assert_eq!((200, format!("{{\"rows\":{ROWS}}}")), (status, reply));

    let snapshot = cluster.configs[follower].for_range(RangeId(1)).snapshot_dir();
    until(&[&cluster.runtimes[follower]], || async {
        let Some((_, restored)) = crate::snapshot::read(&snapshot)? else { return Ok(false) };
        if stored_rows(&restored).await? != ROWS {
            return Ok(false);
        }
        assert!(!restored.tables.contains_key("docs"));
        Ok(true)
    })
    .await?;
    Ok(())
}

/// The invariant: an ingest applies once per session sequence (§6.3). The
/// witness is the count after the committed request is sent again with its
/// sequence, which must replay the first reply and add no rows. The same
/// sequence with another body, an older sequence, an unknown session and a
/// request with no session are refused and add nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invariant_retried_ingest_applies_once() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 8192).await?;
    let all = [0, 1, 2];
    let client_id = register_session(&cluster, &all).await?;
    let send = |path: String, body: &'static str| {
        let cluster = &cluster;
        async move {
            let (_, status, reply) = deliver(cluster, &all, "POST", &path, body).await?;
            anyhow::Ok((status, reply))
        }
    };
    let count = || async {
        let (_, status, reply) = deliver(&cluster, &all, "GET", COUNT, "").await?;
        anyhow::Ok((status, reply))
    };

    let first = send(ingest_path(client_id, 1), DRIFTING).await?;
    assert_eq!(200, first.0, "{}", first.1);
    let retried = send(ingest_path(client_id, 1), DRIFTING).await?;
    assert_eq!((200, "{\"rows\":5}".to_owned()), count().await?);
    assert_eq!(first, retried);

    let reused = send(ingest_path(client_id, 1), "{}\n").await?;
    assert_eq!(409, reused.0, "{}", reused.1);
    assert!(reused.1.contains("sequence reused for different request"), "{}", reused.1);
    assert_eq!(200, send(ingest_path(client_id, 2), "{}\n").await?.0);
    let stale = send(ingest_path(client_id, 1), DRIFTING).await?;
    assert_eq!(409, stale.0, "{}", stale.1);
    assert!(stale.1.contains("stale client sequence"), "{}", stale.1);
    let unknown = send(ingest_path(client_id + 1, 1), "{}\n").await?;
    assert_eq!(400, unknown.0, "{}", unknown.1);
    assert!(unknown.1.contains("unknown client session"), "{}", unknown.1);
    let sessionless = send("/v1/tables/docs/ingest".to_owned(), "{}\n").await?;
    assert_eq!(400, sessionless.0, "{}", sessionless.1);
    assert!(sessionless.1.contains("client_id"), "{}", sessionless.1);
    assert_eq!((200, "{\"rows\":6}".to_owned()), count().await?);
    Ok(())
}

/// `SELECT count(*)` on `table`, run as the node's SQL listener runs it.
async fn sql_count(db: &(impl Catalog + Kv), table: &str) -> Result<usize> {
    let statement = parse(&format!("SELECT count(*) FROM {table}"))?;
    count_output(execute(db, &statement[0]).await?)
}

fn count_output(output: Output) -> Result<usize> {
    let Output::Rows { rows, .. } = output else { bail!("count(*) returned {output:?}") };
    match rows.as_slice() {
        [row] => match row.as_slice() {
            [Value::Int(count)] => Ok(usize::try_from(*count)?),
            other => bail!("count(*) returned {other:?}"),
        },
        other => bail!("count(*) returned {} rows", other.len()),
    }
}

const COUNT: &str = "/v1/tables/docs/count";

/// The route that ingests into `docs` as `sequence` of session `client_id`.
fn ingest_path(client_id: u64, sequence: u64) -> String {
    format!("/v1/tables/docs/ingest?client_id={client_id}&sequence={sequence}")
}

async fn register_session(cluster: &Cluster, nodes: &[usize]) -> Result<u64> {
    let path = "/basisdb.kv.v1.KvService/RegisterSession";
    let (_, status, reply) = deliver(cluster, nodes, "POST", path, "{}").await?;
    if status != 200 {
        bail!("RegisterSession failed: {reply}");
    }
    let session: serde_json::Value = serde_json::from_str(&reply)?;
    Ok(session["clientId"].as_str().unwrap_or_default().parse()?)
}

/// Send a request to the leader among `nodes`, unchanged to each new leader
/// while the reply says the node no longer leads, so an ingest keeps its
/// sequence. Returns the node that answered, and its reply.
async fn deliver(
    cluster: &Cluster,
    nodes: &[usize],
    method: &str,
    path: &str,
    body: &str,
) -> Result<(usize, u16, String)> {
    for _ in 0..10 {
        let leader = wait_for_cluster_leader(&cluster.runtimes, nodes).await?;
        let (status, reply) = request(cluster.configs[leader].client_addr, method, path, body)?;
        if !reply.contains("not leader") && !reply.contains("leadership changed; retry") {
            return Ok((leader, status, reply));
        }
    }
    bail!("leadership kept moving")
}

/// Count the authoritative document rows on this replica.
async fn stored_rows(state: &crate::command::KvState) -> Result<usize> {
    let store = state.read_store();
    let pin = store.pin(store.applied())?;
    let Some(entry) = pin.get(&catalog::name("docs")).await? else { return Ok(0) };
    let id = catalog::dataset_id(&entry.record.value)?;
    Ok(pin.count(&catalog::rows(id)).await?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_and_ingest_share_one_name() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 8192).await?;
    let all = [0, 1, 2];
    let client_id = register_session(&cluster, &all).await?;
    let leader = wait_for_cluster_leader(&cluster.runtimes, &all).await?;
    let db = &*cluster.apis[leader];
    let create = parse("CREATE TABLE docs (id BIGINT PRIMARY KEY)")?;
    let path = ingest_path(client_id, 1);
    let (created, ingested) =
        tokio::join!(execute(db, &create[0]), deliver(&cluster, &all, "POST", &path, "{}\n"),);
    let (_, status, body) = ingested?;
    if created.is_ok() {
        assert_eq!(409, status, "{body}");
        assert!(body.contains("already_exists"), "{body}");
        assert_eq!(0, sql_count(db, "docs").await?);
    } else {
        assert_eq!("42P07", created.unwrap_err().sqlstate());
        assert_eq!(200, status, "{body}");
        assert_eq!(1, sql_count(db, "docs").await?);
    }
    let other = parse("CREATE TABLE second_table (id BIGINT PRIMARY KEY)")?;
    execute(db, &other[0]).await?;
    let (_, status, body) = deliver(
        &cluster,
        &all,
        "POST",
        &format!("/v1/tables/second_table/ingest?client_id={client_id}&sequence=2"),
        "{}\n",
    )
    .await?;
    assert_eq!(409, status, "{body}");
    assert_eq!(0, sql_count(db, "second_table").await?);
    Ok(())
}

#[tokio::test]
async fn migrate_legacy_documents_preserves_rows_and_receipts() -> Result<()> {
    use crate::command::{KvApplyResult, KvCommand, KvEntry, KvState};
    use crate::incarnation::{MemberId, Slot};
    use crate::ingest::CatalogIngest;
    use crate::snapshot::{self, Image};
    use dedalus_raft::RaftNode;

    let mut state = KvState::new();
    let apply = |index, command| KvEntry { at_ms: index, command };
    state.apply_command(1, apply(1, KvCommand::RegisterSession), None).await?;
    let lines: Vec<_> = ["{\"value\":null}", "{\"value\":[1,2]}"]
        .into_iter()
        .cycle()
        .take(1026)
        .map(str::to_owned)
        .collect();
    let count = lines.len();
    state
        .apply_command(
            2,
            apply(
                2,
                KvCommand::Ingest {
                    client_id: 1,
                    sequence: 1,
                    table: "docs".into(),
                    lines: lines.clone(),
                },
            ),
            None,
        )
        .await?;

    // Replay from the legacy metadata shape, which holds both the documents and the receipt.
    let snapshot = postcard::to_stdvec(&state)?;
    let mut state: KvState = postcard::from_bytes(&snapshot)?;
    state.apply_command(3, apply(3, KvCommand::MigrateCatalog), None).await?;
    state.apply_command(4, apply(4, KvCommand::MigrateCatalog), None).await?;
    assert_eq!(0, stored_rows(&state).await?, "a partially copied dataset is named");
    let dir = tempfile::tempdir()?;
    let voter = MemberId::first(Slot(0)).node();
    let raft = RaftNode::new(crate::raft_config(Slot(0)), &[voter]);
    let image = Image::new(raft.snapshot_meta().clone(), &state)?;
    let path = snapshot::write_temp(dir.path(), &image)?;
    let (_, mut state) = snapshot::read_file(&path)?;
    state.apply_command(5, apply(5, KvCommand::MigrateCatalog), None).await?;
    assert_eq!(count, stored_rows(&state).await?);
    let retry = KvCommand::CatalogIngest(CatalogIngest {
        client_id: 1,
        sequence: 1,
        table: "docs".into(),
        lines,
        seed: [1; 16],
        limit: 1,
    });
    let result = state.apply_command(6, apply(6, retry), None).await?;
    assert!(matches!(result, KvApplyResult::Ingest { index: 2, rows } if rows == count));
    assert_eq!(count, stored_rows(&state).await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_reads_sql_and_documents_from_sorted_runs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_runs(dir.path(), &[]).await?;
    let all = [0, 1, 2];
    let client_id = register_session(&cluster, &all).await?;
    for sequence in 1..=10 {
        let path = ingest_path(client_id, sequence);
        let (_, status, reply) =
            deliver(&cluster, &all, "POST", &path, "{\"marker\":true}\n").await?;
        assert_eq!(200, status, "{reply}");
    }
    run(&cluster, &all, "CREATE TABLE row_data (id BIGINT PRIMARY KEY)").await?;
    run(&cluster, &all, "INSERT INTO row_data VALUES (3)").await?;
    assert_eq!(1, count_output(run(&cluster, &all, "SELECT count(*) FROM row_data").await?)?);
    assert_eq!(10, count_output(run(&cluster, &all, "SELECT count(*) FROM docs").await?)?);

    let leader = wait_for_cluster_leader(&cluster.runtimes, &all).await?;
    cluster.kill(leader);
    let survivors = all.into_iter().filter(|slot| *slot != leader).collect::<Vec<_>>();
    assert_eq!(1, count_output(run(&cluster, &survivors, "SELECT count(*) FROM row_data").await?)?);
    assert_eq!(10, count_output(run(&cluster, &survivors, "SELECT count(*) FROM docs").await?)?);
    Ok(())
}
