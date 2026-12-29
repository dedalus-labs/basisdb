//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The live feed is a bounded cache. History is authoritative.

use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Result, ensure};
use basisdb_mvcc::{Event, Op, Record, Txn, Value};
use basisdb_storage::{Engine, EngineOptions};
use connectrpc::ErrorCode;
use object_store::{local::LocalFileSystem, path::Path};
use tokio::sync::RwLock;

use super::{Changed, Changes};
use crate::{command::KvState, read_store::ReadStore};

const BLOCK: usize = 32 * 1024;
const COUNT: usize = 32;

fn events(revision: u64) -> Vec<Event> {
    (0..COUNT)
        .map(|i| Event {
            revision,
            key: i.to_be_bytes().to_vec(),
            record: Some(Record {
                create_revision: revision,
                version: 1,
                value: Value::Bytes(vec![17; BLOCK]),
            }),
        })
        .collect()
}

/// A stalled watcher must not retain a full feed of large transactions.
#[test]
fn large_revisions_are_bounded_by_payload_as_well_as_count() -> Result<()> {
    let changes = Changes::default();
    let mut stalled = changes.subscribe();
    let mut other = changes.subscribe();
    for revision in 1..=12 {
        changes.publish(events(revision));
    }
    let mut retained = 0;
    for _ in 1..=12 {
        if matches!(stalled.try_recv()?, Changed::Events(_)) {
            retained += BLOCK * COUNT;
        }
    }
    assert!(retained > 0 && retained <= super::LIVE_BYTES, "retained {retained} bytes of values");
    // Reading one receiver must not release payloads another still holds.
    assert!(changes.budget.available_permits() < super::LIVE_BYTES);
    for _ in 1..=12 {
        other.try_recv()?;
    }
    assert_eq!(changes.budget.available_permits(), super::LIVE_BYTES);
    Ok(())
}

fn following(state: KvState) -> super::Following {
    super::Following {
        changes: state.changes.subscribe(),
        state: Arc::new(RwLock::new(state)),
        keys: (Bound::Included(b"a".to_vec()), Bound::Excluded(b"d".to_vec())),
        last: 0,
        behind: false,
        ready: std::collections::VecDeque::new(),
    }
}

async fn put(watch: &super::Following, revision: u64, engine: Option<&mut Engine>) -> Result<()> {
    let state = watch.state.read().await.clone();
    let writer = state.read_store().writer(engine)?;
    let success = [b"c", b"x", b"a"]
        .iter()
        .map(|key| Op::Put {
            key: key.to_vec(),
            value: Value::Bytes(revision.to_be_bytes().to_vec()),
        })
        .collect();
    let outcome =
        state.apply_operations(revision, Txn { success, ..Txn::default() }, writer).await?;
    state.changes.publish(outcome.events);
    Ok(())
}

/// A full cache issues one marker per revision. Rebuilding from disk after
/// a flush must give the same ordering, filtering, and metadata as live data.
async fn replay(mut engine: Option<Engine>) -> Result<()> {
    let mut state = KvState::new();
    if let Some(db) = &engine {
        state.store = ReadStore::Runs(db.reader().clone());
    }
    let mut watch = following(state);
    let budget = watch.state.read().await.changes.budget.clone();
    let permit = budget.clone().try_acquire_many_owned(u32::try_from(super::LIVE_BYTES)?)?;
    put(&watch, 1, engine.as_mut()).await?;
    put(&watch, 2, engine.as_mut()).await?;
    if let Some(db) = &mut engine {
        db.flush(2).await?;
    }
    drop(permit);
    put(&watch, 3, engine.as_mut()).await?;
    for version in 1..=3 {
        let response = watch.next().await?;
        assert_eq!(response.revision, version);
        assert_eq!(response.events.len(), 2);
        for (event, key) in response.events.iter().zip([b"a", b"c"]) {
            let kv = &event.kv;
            assert_eq!(kv.key, key);
            assert_eq!(kv.value, version.to_be_bytes());
            assert_eq!(kv.create_revision, 1);
            assert_eq!(kv.version, version);
        }
    }
    assert_eq!(budget.available_permits(), super::LIVE_BYTES);
    Ok(())
}

#[tokio::test]
async fn a_live_marker_recovers_the_exact_revision_on_both_stores() -> Result<()> {
    replay(None).await?;
    let dir = tempfile::tempdir()?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
    let db = Engine::open(store, Path::from("watch"), EngineOptions::default()).await?;
    replay(Some(db)).await
}

#[tokio::test]
async fn compacted_history_is_reported_to_a_marker_reader() -> Result<()> {
    let mut watch = following(KvState::new());
    let state = watch.state.read().await;
    let permit =
        state.changes.budget.clone().try_acquire_many_owned(u32::try_from(super::LIVE_BYTES)?)?;
    let ReadStore::Memory(store) = state.read_store() else { anyhow::bail!("expected memory") };
    drop(state);
    put(&watch, 1, None).await?;
    drop(permit);
    store.compact(1)?;
    let error =
        watch.next().await.err().ok_or_else(|| anyhow::anyhow!("compacted revision delivered"))?;
    ensure!(error.code == ErrorCode::OutOfRange, "unexpected error {error}");
    Ok(())
}
