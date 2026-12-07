//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use basisdb_proto::generated::basisdb::admin::v1::{
    AdminServiceClient, BackupRange, DigestRequest,
};
use basisdb_proto::generated::basisdb::kv::v1::{KvServiceClient, RangeRequest, RangeResponse};
use connectrpc::client::{ClientConfig, HttpClient};
use futures_util::TryStreamExt;
use hegel::TestCase;
use hegel::generators as gs;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use super::{put_command, test_config, until};
use crate::backup::{Repository, UploadGate, handle, restore_from};
use crate::command::{KvApplyResult, KvCommand};
use crate::range::{Range, Ranges};
use crate::service::{KvApi, kv_app};
use crate::{ClusterKey, Durability, IncarnationStore, NodeConfig, Rollback};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_restore_preserves_range_digest() -> Result<()> {
    round_trip(None, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_backup_restore_round_trip() -> Result<()> {
    round_trip(Some(ClusterKey::from_bytes(&[7; 32])?), false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_sorted_run_backup_restore_round_trip() -> Result<()> {
    round_trip(Some(ClusterKey::from_bytes(&[8; 32])?), true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_upload_does_not_block_writes() -> Result<()> {
    let path = tempfile::tempdir()?;
    let source_config = test_config(&path.path().join("source"));
    let gate = Arc::new(UploadGate::default());
    let mut repository = Repository::new(Arc::new(InMemory::new()), ObjectPath::from("slow"), None);
    repository.upload_gate = Some(gate.clone());
    let source = Running::start(&source_config, Some(repository.clone())).await?;
    let range = source.ranges.first();
    let client = register(range).await?;
    put(range, client, 1, b"before upload").await?;
    let expected = source.range(0).await?;
    let api = source.api.clone();
    let uploading = tokio::spawn(async move { handle(&api, "cut", 1).await });
    tokio::time::timeout(Duration::from_secs(20), gate.entered.notified()).await?;
    // The first chunk is ready to upload. The source can commit while the upload is held.
    assert!(!uploading.is_finished());
    put(range, register(range).await?, 1, b"during upload").await?;
    assert!(!uploading.is_finished());
    gate.release.notify_one();
    let cut = uploading.await??;
    handle(&source.api, "cut", 0).await?;
    let seed = test_config(&path.path().join("seed"));
    let (restored, written) = tokio::join!(restore_from(&seed, &repository, "cut"), async {
        put(range, register(range).await?, 1, b"during restore").await
    },);
    restored?;
    written?;
    let target = Running::start(&seed, None).await?;
    assert_eq!(target.range(cut.ranges[0].revision).await?.kvs, expected.kvs);
    Ok(())
}

#[hegel::test(test_cases = 6)]
fn restored_range_matches_source_at_backup_revision(tc: TestCase) {
    let steps = tc.draw(gs::integers::<u8>().min_value(0).max_value(12));
    let commands: Vec<_> = (0..steps)
        .map(|_| (tc.draw(gs::integers::<u8>().min_value(0).max_value(3)), tc.draw(gs::booleans())))
        .collect();
    let sorted = tc.draw(gs::booleans());
    let executor =
        tokio::runtime::Builder::new_multi_thread().worker_threads(3).enable_all().build().unwrap();
    executor.block_on(history(&commands, sorted)).unwrap();
}

async fn history(commands: &[(u8, bool)], runs: bool) -> Result<()> {
    let path = tempfile::tempdir()?;
    let mut source = test_config(&path.path().join("source"));
    source.run_store_dir = runs.then(|| path.path().join("source-runs"));
    let repository = Repository::new(Arc::new(InMemory::new()), ObjectPath::from("history"), None);
    let source = Running::start(&source, Some(repository.clone())).await?;
    let range = source.ranges.first();
    let client = register(range).await?;
    let mut live = std::collections::BTreeMap::new();
    for (position, (number, delete)) in commands.iter().enumerate() {
        let key = format!("key-{number}");
        let sequence = position as u64 + 1;
        if *delete {
            let command = KvCommand::Delete {
                client_id: client,
                sequence,
                namespace: "test".into(),
                key: key.clone(),
                if_match: String::new(),
            };
            // Deleting a missing key is refused by the v1 API, but still applies an entry.
            let deleted = range.runtime.propose(command).await;
            if live.remove(&key).is_some() {
                deleted?;
            }
        } else {
            let mut command = put_command(client, sequence, false);
            if let KvCommand::Put { key: target, body, .. } = &mut command {
                target.clone_from(&key);
                *body = vec![*number, u8::try_from(position)?];
            }
            range.runtime.propose(command).await?;
            *live.entry(key).or_insert(0) += 1;
        }
    }
    let capture = handle(&source.api, "history", 1).await?;
    let revision = capture.ranges[0].revision;
    let expected = source.range(revision).await?;
    assert_eq!(expected.kvs.len(), live.len());
    for (key, (expected_key, writes)) in expected.kvs.iter().zip(&live) {
        assert_eq!(key.key.as_slice(), format!("test\0{expected_key}").as_bytes());
        assert_eq!(key.version, *writes);
    }
    put(range, client, commands.len() as u64 + 1, b"after the cut").await?;
    handle(&source.api, "history", 0).await?;

    let mut seed = test_config(&path.path().join("seed"));
    seed.run_store_dir = runs.then(|| path.path().join("seed-runs"));
    restore_from(&seed, &repository, "history").await?;
    let target = Running::start(&seed, None).await?;
    let actual = target.range(revision).await?;
    assert_eq!(actual.kvs, expected.kvs);
    Ok(())
}

async fn round_trip(key: Option<ClusterKey>, runs: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut source = test_config(&dir.path().join("source"));
    source.split_keys = vec![b"z".to_vec()];
    source.encryption = key.clone();
    source.run_store_dir = runs.then(|| dir.path().join("source-runs"));
    let objects = Arc::new(InMemory::new());
    let repository = Repository::new(objects.clone(), ObjectPath::from("repo"), key.clone());
    let running = Running::start(&source, Some(repository.clone())).await?;

    let first = running.ranges.first();
    let client = register(first).await?;
    put(first, client, 1, b"before backup").await?;
    let row = r#"{"value":42}"#.to_owned();
    first
        .runtime
        .propose(KvCommand::Ingest {
            client_id: client,
            sequence: 2,
            table: "records".into(),
            lines: vec![row.clone()],
        })
        .await?;
    let captured = handle(&running.api, "cut", 1).await?;
    let range_cut = &captured.ranges[0];
    let expected = running.digest(range_cut).await?;
    assert_eq!(range_cut.digest, expected);
    assert!(handle(&running.api, "cut", 0).await.is_err());

    let mut seed = test_config(&dir.path().join("seed"));
    seed.split_keys = source.split_keys.clone();
    let encrypted = key.is_some();
    seed.encryption = key;
    seed.run_store_dir = runs.then(|| dir.path().join("seed-runs"));
    seed.durability = Durability::Rollback(Rollback {
        counter: IncarnationStore::new(
            objects.clone(),
            ObjectPath::from("incarnations"),
            "seed".into(),
        ),
        admin_token: None,
    });
    assert!(restore_from(&seed, &repository, "cut").await.is_err());

    put(first, client, 3, b"after backup").await?;
    for range in running.ranges.iter().skip(1) {
        handle(&running.api, "cut", range.id.0).await?;
    }
    let manifest = handle(&running.api, "cut", 0).await?;
    assert_eq!(manifest.ranges.len(), 2);
    source.client_peers.insert(source.slot, running.address);
    let report = crate::backup_cluster(&source, None, "cut").await?;
    let report: serde_json::Value = serde_json::from_str(&report)?;
    assert_eq!(report["ranges"].as_array().unwrap().len(), 2);
    assert_eq!(handle(&running.api, "cut", 1).await?.ranges[0].digest, expected);
    let target_path = Path::new(seed.storage.data_dir.as_str());
    let mut wrong_layout = seed.clone();
    wrong_layout.split_keys.clear();
    assert!(restore_from(&wrong_layout, &repository, "cut").await.is_err());
    assert!(!target_path.exists());

    let chunks = objects
        .list(Some(&ObjectPath::from("repo/backups/cut/chunks")))
        .try_collect::<Vec<_>>()
        .await?;
    let chunk = &chunks[0].location;
    let original = objects.get(chunk).await?.bytes().await?;
    objects.delete(chunk).await?;
    assert!(restore_from(&seed, &repository, "cut").await.is_err());
    assert!(!target_path.exists());
    objects.put(chunk, b"truncated".to_vec().into()).await?;
    assert!(restore_from(&seed, &repository, "cut").await.is_err());
    assert!(!target_path.exists());
    objects.put(chunk, original.into()).await?;

    if encrypted {
        for chunk in chunks {
            let bytes = objects.get(&chunk.location).await?.bytes().await?;
            assert!(!bytes.windows(b"before backup".len()).any(|part| part == b"before backup"));
        }
        let wrong = ClusterKey::from_bytes(&[0; 32])?;
        let wrong_repository =
            Repository::new(objects.clone(), ObjectPath::from("repo"), Some(wrong.clone()));
        let mut wrong_seed = seed.clone();
        wrong_seed.encryption = Some(wrong);
        assert!(restore_from(&wrong_seed, &wrong_repository, "cut").await.is_err());
        assert!(!target_path.exists());
    }

    restore_from(&seed, &repository, "cut").await?;
    assert!(restore_from(&seed, &repository, "cut").await.is_err());
    if runs {
        // Model interruption after publishing the external run store and before naming the seed.
        fs_err::remove_dir_all(target_path)?;
        restore_from(&seed, &repository, "cut").await?;
    }
    let target = Running::start(&seed, None).await?;
    for cut in &manifest.ranges {
        assert_eq!(target.digest(cut).await?, cut.digest);
    }
    let target_range = target.ranges.first();
    assert_eq!(target_range.state.read().await.tables["records"], [row]);
    let target_client = register(target_range).await?;
    assert_ne!(target_client, client);
    put(target_range, target_client, 1, b"new cluster").await?;
    assert!(target_range.runtime.progress().applied > range_cut.snapshot_index);
    Ok(())
}

struct Running {
    ranges: Arc<Ranges>,
    api: Arc<KvApi>,
    address: std::net::SocketAddr,
    client: AdminServiceClient<HttpClient>,
    kv: KvServiceClient<HttpClient>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Running {
    async fn start(config: &NodeConfig, repository: Option<Repository>) -> Result<Self> {
        let ranges = Arc::new(Ranges::open(config).await?);
        let mut api = KvApi::new(ranges.clone());
        api.backup = repository;
        let api = Arc::new(api);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let endpoint = ClientConfig::new(format!("http://{address}").parse()?);
        let client = AdminServiceClient::new(HttpClient::plaintext(), endpoint.clone());
        let kv = KvServiceClient::new(HttpClient::plaintext(), endpoint);
        let app = kv_app(api.clone());
        let mut tasks = vec![tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        })];
        for range in ranges.iter() {
            let runtime = range.runtime.clone();
            tasks.push(tokio::spawn(async move {
                let _ = runtime.run().await;
            }));
        }
        let running = Self { ranges, api, address, client, kv, tasks };
        for range in running.ranges.iter() {
            until(&[&range.runtime], || async { Ok(range.runtime.progress().is_leader) }).await?;
        }
        Ok(running)
    }

    async fn digest(&self, cut: &BackupRange) -> Result<String> {
        let digest = self
            .client
            .digest(DigestRequest {
                range_id: cut.range_id,
                revision: cut.revision,
                ..Default::default()
            })
            .await?
            .into_owned();
        Ok(digest.digest)
    }

    async fn range(&self, revision: u64) -> Result<RangeResponse> {
        let request =
            RangeRequest { key: vec![0], range_end: vec![0], revision, ..Default::default() };
        Ok(self.kv.range(request).await?.into_owned())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn register(range: &Range) -> Result<u64> {
    let KvApplyResult::RegisterSession(session) =
        range.runtime.propose(KvCommand::RegisterSession).await?
    else {
        anyhow::bail!("unexpected session result");
    };
    Ok(session.client_id)
}

async fn put(range: &Range, client: u64, sequence: u64, value: &[u8]) -> Result<()> {
    let mut command = put_command(client, sequence, false);
    if let KvCommand::Put { body, .. } = &mut command {
        *body = value.to_vec();
    }
    range.runtime.propose(command).await?;
    Ok(())
}
