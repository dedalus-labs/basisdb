//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Fenced handoff and committed decisions through the real Raft applier.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use basisdb_proto::generated::basisdb::kv::v1::TxnRequest;
use connectrpc::ErrorCode;
use futures_util::StreamExt;

use super::group::{MOVES, moved};
use super::meta_range::wait_for_generation;
use super::versioned::{put, range};
use super::{test_config, wait_for_runtime_leader};
use crate::command::{KvApplyResult, KvCommand};
use crate::range::{RangeId, Ranges};
use crate::service::KvApi;
use crate::topology::{MergeDecision, MergePair};
use crate::transport::{RangeAnswer, RangeCall};

#[tokio::test]
async fn merge_fences_writes_moves_history_and_reopens_with_one_owner() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut config = test_config(&root.path().join("node"));
    config.durability = crate::incarnation::Durability::Stable;
    config.run_store_dir = Some(root.path().join("runs"));
    config.split_keys = vec![b"m".to_vec()];
    config.online_merges = true;
    config.merge_split_bytes = Some(512 * 1024 * 1024);

    let ranges = Arc::new(Ranges::open(&config).await?);
    let api = KvApi::new(ranges.clone());
    let driver = tokio::spawn({
        let ranges = ranges.clone();
        async move {
            futures_util::future::try_join_all(ranges.all().map(|r| r.runtime.clone().run())).await
        }
    });
    let catalog = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::meta::run(&ranges).await }
    });
    wait_for_generation(&ranges, 1).await?;
    let left = ranges.get(RangeId(1)).context("left range")?;
    let right = ranges.get(RangeId(2)).context("right range")?;
    wait_for_runtime_leader(&left.runtime).await?;
    wait_for_runtime_leader(&right.runtime).await?;

    let txn = |key: &[u8], value: &[u8]| TxnRequest {
        success: vec![put(key, value)],
        ..Default::default()
    };
    assert!(api.txn_apply(txn(b"a", b"left")).await?.succeeded);
    let KvApplyResult::RegisterSession(session) = right
        .runtime
        .propose(KvCommand::RegisterRangedSession { range: right.id, key: b"z".to_vec() })
        .await?
    else {
        anyhow::bail!("right range did not register the client");
    };
    let original = TxnRequest { client_id: session.client_id, sequence: 1, ..txn(b"z", b"right") };
    let result = api.txn_apply(original.clone()).await?;
    assert!(result.succeeded);
    let pair = MergePair {
        left: ranges.descriptor(&left).context("left descriptor")?,
        right: ranges.descriptor(&right).context("right descriptor")?,
    };
    let KvApplyResult::MergeFenced(fence) =
        right.runtime.propose(KvCommand::FenceMerge { pair }).await?
    else {
        anyhow::bail!("right range did not commit its fence");
    };
    let competing_split = crate::topology::Split {
        previous: fence.pair.right.clone(),
        at: b"t".to_vec(),
        child: RangeId(3),
    };
    assert!(matches!(
        right.runtime.propose(KvCommand::SplitRange(competing_split)).await,
        Err(error) if error.code == ErrorCode::Aborted
    ));
    assert!(ranges.get(RangeId(3)).is_none());
    assert_eq!(
        api.txn_apply(txn(b"z", b"refused")).await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert_eq!(api.range_at(range(b"z", b"", 0)).await.unwrap_err().code, ErrorCode::Unavailable);
    assert_eq!(api.range_at(range(b"z", b"", fence.closed)).await?.kvs[0].value, b"right");
    assert!(api.txn_apply(txn(b"a", b"left during fence")).await?.succeeded);
    left.runtime.propose(KvCommand::PrepareMerge(fence.clone())).await?;
    assert_eq!(
        api.txn_apply(txn(b"a", b"refused on left")).await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert_eq!(api.range_at(range(b"a", b"", 0)).await?.kvs[0].value, b"left during fence");

    let worker = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::merge::run(&ranges, 512 * 1024 * 1024).await }
    });
    wait_for_generation(&ranges, 2).await?;
    assert_eq!(ranges.live().count(), 1);
    let after = api.range_at(range(b"a", b"zz", 0)).await?;
    assert_eq!(after.kvs.len(), 2);
    assert_eq!(after.kvs[0].value, b"left during fence");
    assert_eq!(after.kvs[1].value, b"right");
    left.runtime.propose(KvCommand::Compact { below: after.revision }).await?;
    assert_eq!(api.txn_apply(original).await?, result);
    assert!(api.txn_apply(txn(b"z", b"destination")).await?.succeeded);
    tokio::time::timeout(Duration::from_secs(10), async {
        while right.state.read().await.topology.retired != Some(fence.id) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        right.runtime.ended().await;
    })
    .await
    .context("durable source retirement")?;

    worker.abort();
    catalog.abort();
    let _ = worker.await;
    let _ = catalog.await;
    for range in ranges.all() {
        range.runtime.stop();
    }
    driver.await??;
    ranges.shutdown(&config).await?;
    drop((api, ranges, left, right));

    let reopened = Arc::new(Ranges::open(&config).await?);
    let driver = tokio::spawn({
        let ranges = reopened.clone();
        async move {
            futures_util::future::try_join_all(ranges.all().map(|r| r.runtime.clone().run())).await
        }
    });
    let catalog = tokio::spawn({
        let ranges = reopened.clone();
        async move { crate::meta::run(&ranges).await }
    });
    wait_for_generation(&reopened, 2).await?;
    wait_for_runtime_leader(&reopened.first().runtime).await?;
    let api = KvApi::new(reopened.clone());
    assert_eq!(reopened.live().count(), 1);
    assert_eq!(api.range_at(range(b"z", b"", 0)).await?.kvs[0].value, b"destination");
    let retired = reopened.get(RangeId(2)).context("retired range record")?;
    assert_eq!(retired.state.read().await.topology.retired, Some(fence.id));
    assert!(retired.runtime.read_index().await.is_err());
    catalog.abort();
    let _ = catalog.await;
    for range in reopened.all() {
        range.runtime.stop();
    }
    driver.await??;
    reopened.shutdown(&config).await?;
    Ok(())
}

#[tokio::test]
async fn a_committed_abort_prevents_a_delayed_install_and_releases_the_fence() -> Result<()> {
    abort_merge(crate::TimeConfig::LogIndex, false).await
}

#[tokio::test]
async fn merge_freezes_the_source_until_the_matching_release() -> Result<()> {
    abort_merge(crate::TimeConfig::Local, false).await
}

#[tokio::test]
async fn prepare_aborts_when_a_vote_races_the_drain_check() -> Result<()> {
    abort_merge(crate::TimeConfig::Local, true).await
}

async fn abort_merge(time: crate::TimeConfig, race_prepare: bool) -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut config = test_config(root.path());
    config.time = time;
    config.split_keys = vec![b"m".to_vec()];
    let ranges = Arc::new(Ranges::open(&config).await?);
    let driver = tokio::spawn({
        let ranges = ranges.clone();
        async move {
            futures_util::future::try_join_all(ranges.all().map(|r| r.runtime.clone().run())).await
        }
    });
    let catalog = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::meta::run(&ranges).await }
    });
    wait_for_generation(&ranges, 1).await?;
    let left = ranges.get(RangeId(1)).context("left range")?;
    let right = ranges.get(RangeId(2)).context("right range")?;
    wait_for_runtime_leader(&left.runtime).await?;
    wait_for_runtime_leader(&right.runtime).await?;
    let pair = MergePair {
        left: ranges.descriptor(&left).context("left descriptor")?,
        right: ranges.descriptor(&right).context("right descriptor")?,
    };
    let KvApplyResult::MergeFenced(fence) =
        right.runtime.propose(KvCommand::FenceMerge { pair }).await?
    else {
        anyhow::bail!("right range did not commit its fence");
    };
    if let Some(clock) = &right.runtime.clock {
        let request = TxnRequest {
            success: vec![put(b"a", b"left"), put(b"z", b"right")],
            ..Default::default()
        };
        let (txn, _) = crate::txn::admit(&request)?;
        let parts = crate::cross_range::plan(&ranges, &txn)?;
        let attempt = basisdb_mvcc::admission::Attempt {
            id: 1,
            revision: clock.attempt(clock.snapshot()? + (150_000 << 11))?,
            participants: parts.keys().copied().collect(),
            fingerprint: [1; 32],
        };
        let frozen = right.runtime.closed();
        assert!(attempt.revision > frozen);
        assert!(right.state.read().await.readable(frozen).is_ok());
        let vote = left
            .call(RangeCall::Admit {
                attempt: attempt.clone(),
                part: parts
                    .into_iter()
                    .find(|(peer, _)| peer.range == left.id.0)
                    .context("left participant")?
                    .1,
            })
            .await?;
        assert!(matches!(vote, RangeAnswer::Admitted(basisdb_mvcc::admission::Vote::Admitted)));
        if race_prepare {
            let reply = left.runtime.propose(KvCommand::PrepareMerge(fence.clone())).await?;
            assert!(matches!(reply, KvApplyResult::MergeOutcome(MergeDecision::Aborted)));
        } else {
            crate::merge::resolve(&ranges, &right, &fence).await?;
        }
        assert_eq!(
            left.state.read().await.topology.decisions.get(&fence.id),
            Some(&MergeDecision::Aborted)
        );
        assert!(matches!(right.call(RangeCall::Close(attempt.revision)).await,
            Err(error) if error.code == ErrorCode::Unavailable));
        // A proposal already queued before the fence must also be refused at apply.
        assert!(matches!(right.runtime.propose_at(KvCommand::Close, attempt.revision).await,
            Err(error) if error.code == ErrorCode::Unavailable));
        assert_eq!(right.runtime.closed(), frozen);
        assert_eq!(right.state.read().await.cross.admitted.closed(), frozen);
        let answer = right.call(RangeCall::Status(attempt.clone())).await?;
        assert!(matches!(answer, RangeAnswer::Status(
            basisdb_mvcc::admission::Status::Missing { closed }) if closed == frozen));
        let answer = right
            .call(RangeCall::Status(basisdb_mvcc::admission::Attempt {
                revision: frozen.saturating_sub(1),
                ..attempt.clone()
            }))
            .await?;
        assert!(matches!(answer, RangeAnswer::Decided(record)
            if record.decision == crate::cross_range::Decision::Abort));
        left.call(RangeCall::Decide { attempt, decision: crate::cross_range::Decision::Abort })
            .await?;
        assert!(left.state.read().await.drained());
    }
    let committed = left.runtime.propose(KvCommand::AbortMerge { id: fence.id }).await?;
    assert!(matches!(committed, KvApplyResult::MergeOutcome(MergeDecision::Aborted)));
    let replay = left
        .runtime
        .propose(KvCommand::InstallMerge(crate::topology::MergeInstall {
            fence: fence.clone(),
            manifest: [0; 32],
        }))
        .await?;
    assert!(matches!(replay, KvApplyResult::MergeOutcome(MergeDecision::Aborted)));
    let frozen = right.runtime.closed();
    right.runtime.propose(KvCommand::ReleaseMerge { id: fence.id }).await?;
    if !time.is_legacy() {
        assert!(right.runtime.closed() > frozen);
    }
    assert_eq!(ranges.live().count(), 2);
    let api = KvApi::new(ranges.clone());
    for key in [b"a", b"z"] {
        let txn = TxnRequest { success: vec![put(key, b"after abort")], ..Default::default() };
        assert!(api.txn_apply(txn).await?.succeeded);
    }
    catalog.abort();
    let _ = catalog.await;
    for range in ranges.all() {
        range.runtime.stop();
    }
    driver.await??;
    ranges.shutdown(&config).await?;
    Ok(())
}

#[tokio::test]
async fn split_bootstraps_a_new_group_then_the_small_children_merge() -> Result<()> {
    split_and_merge(crate::TimeConfig::LogIndex).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timestamped_transaction_survives_split_and_merge() -> Result<()> {
    split_and_merge(crate::TimeConfig::Local).await
}

async fn split_and_merge(time: crate::TimeConfig) -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut config = test_config(&root.path().join("node"));
    config.time = time;
    config.durability = crate::incarnation::Durability::Stable;
    config.run_store_dir = Some(root.path().join("runs"));
    config.online_merges = true;
    config.merge_split_bytes = Some(512 * 1024 * 1024);
    let ranges = Arc::new(Ranges::open(&config).await?);
    let driver = tokio::spawn({
        let ranges = ranges.clone();
        async move {
            futures_util::future::try_join_all(ranges.all().map(|r| r.runtime.clone().run())).await
        }
    });
    let catalog = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::meta::run(&ranges).await }
    });
    wait_for_generation(&ranges, 1).await?;
    wait_for_runtime_leader(&ranges.first().runtime).await?;
    let api = KvApi::new(ranges.clone());
    assert!(
        api.txn_apply(TxnRequest {
            success: vec![put(b"a", b"left"), put(b"z", b"right")],
            ..Default::default()
        })
        .await?
        .succeeded
    );
    let mut watch = if time.is_legacy() {
        None
    } else {
        Some(
            api.watch_from(basisdb_proto::generated::basisdb::kv::v1::WatchRequest {
                key: b"a".to_vec(),
                range_end: b"zz".to_vec(),
                ..Default::default()
            })
            .await?,
        )
    };
    let mut retry = None;
    let descriptor = ranges.descriptor(ranges.first()).context("initial range")?;
    let child_id = crate::meta::schedule_split(&ranges, descriptor.clone(), b"m".to_vec()).await?;
    assert_eq!(child_id, RangeId(2));
    assert_eq!(
        crate::meta::schedule_split(&ranges, descriptor.clone(), b"m".to_vec()).await?,
        child_id
    );
    let conflict = crate::meta::schedule_split(&ranges, descriptor, b"n".to_vec()).await;
    assert_eq!(conflict.expect_err("conflicting split").code, ErrorCode::Aborted);
    let split_worker = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::merge::run(&ranges, 1).await }
    });
    wait_for_generation(&ranges, 2).await?;
    let child = ranges.get(RangeId(2)).context("split child")?;
    wait_for_runtime_leader(&child.runtime).await?;
    assert_eq!(ranges.live().count(), 2);
    assert_eq!(api.range_at(range(b"a", b"", 0)).await?.kvs[0].value, b"left");
    assert_eq!(api.range_at(range(b"z", b"", 0)).await?.kvs[0].value, b"right");
    split_worker.abort();
    let _ = split_worker.await;
    if !time.is_legacy() {
        let KvApplyResult::RegisterSession(session) = child
            .runtime
            .propose(KvCommand::RegisterRangedSession { range: child.id, key: b"z".to_vec() })
            .await?
        else {
            anyhow::bail!("missing session")
        };
        let txn = TxnRequest {
            client_id: session.client_id,
            sequence: 1,
            success: vec![put(b"a", b"left"), put(b"z", b"right")],
            ..Default::default()
        };
        let response = api.txn_apply(txn.clone()).await?;
        assert!(response.succeeded);
        let snapshot = api.range_at(range(b"a", b"zz", response.revision)).await?;
        assert_eq!(snapshot.kvs.len(), 2);
        assert!(snapshot.kvs.iter().all(|kv| kv.mod_revision == response.revision));
        let attempt = child.state.read().await.cross.requests[&session.client_id].attempt.clone();
        let token = ranges.transport().transaction_token(&attempt)?;
        retry = Some((txn, response, token));
    }
    let merge_worker = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::merge::run(&ranges, 512 * 1024 * 1024).await }
    });
    wait_for_generation(&ranges, 3).await?;
    let all = api.range_at(range(b"a", b"zz", 0)).await?;
    assert_eq!(all.kvs.len(), 2);
    assert_eq!(all.kvs[1].value, b"right");
    assert_eq!(ranges.live().count(), 1);
    if let Some((txn, response, token)) = retry {
        let status = api.transaction_outcome(&token).await?;
        assert_eq!(status.state.as_known(),Some(basisdb_proto::generated::basisdb::kv::v1::transaction_status_response::State::STATE_COMMITTED));
        let replay = api.txn_apply(txn.clone()).await?;
        assert_eq!(response.revision, replay.revision);
        let stream = watch.as_mut().context("watch was not started")?;
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await?
            .context("watch ended")??;
        assert_eq!(event.revision, response.revision);
        assert_eq!(event.events.len(), 2);
        let owner = ranges.first();
        let below = api
            .txn_apply(TxnRequest { success: vec![put(b"zz", b"advance")], ..Default::default() })
            .await?
            .revision;
        assert!(below > response.revision);
        owner.runtime.propose(KvCommand::Compact { below }).await?;
        assert!(owner.state.read().await.read_store().watermark() > response.revision);
        assert_eq!(api.txn_apply(txn).await?.revision, response.revision);
        let latest = api.range_at(range(b"a", b"zz", 0)).await?;
        assert_eq!(latest.kvs.len(), 2);
        assert!(latest.kvs.iter().all(|kv| kv.mod_revision == response.revision));
    }
    merge_worker.abort();
    catalog.abort();
    let _ = merge_worker.await;
    let _ = catalog.await;
    for range in ranges.all() {
        range.runtime.stop();
    }
    driver.await??;
    ranges.shutdown(&config).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_recovers_after_the_right_leader_disappears_at_the_fence() -> Result<()> {
    recover_after_fence(RangeId(2)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_recovers_after_the_left_leader_disappears_at_the_fence() -> Result<()> {
    recover_after_fence(RangeId(1)).await
}

async fn recover_after_fence(lost: RangeId) -> Result<()> {
    let root = tempfile::tempdir()?;
    let cluster = super::cluster::Cluster::start_topology(root.path()).await?;
    for api in &cluster.apis {
        wait_for_generation(&api.ranges, 1).await?;
    }
    let cluster_ref = &cluster;
    let leader = move |id: RangeId, skip: Option<usize>| async move {
        tokio::time::timeout(Duration::from_secs(20), async move {
            loop {
                for (node, api) in cluster_ref.apis.iter().enumerate() {
                    if skip != Some(node)
                        && let Some(range) = api.ranges.get(id)
                        && range.runtime.progress().is_leader
                        && range.runtime.topology_barrier().await.is_ok()
                    {
                        return node;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
    };
    // A loaded host can move either leader between discovery and a call, so
    // each call retries on the refusal that names a move, as a client does.
    for (id, key, value) in [(RangeId(1), b"a", b"left".as_slice()), (RangeId(2), b"z", b"right")] {
        let mut attempts = 0;
        loop {
            let node = leader(id, None).await?;
            let request = TxnRequest { success: vec![put(key, value)], ..Default::default() };
            match cluster.apis[node].txn_apply(request).await {
                Ok(reply) => {
                    assert!(reply.succeeded);
                    break;
                }
                Err(error) if moved(&error) && attempts < MOVES => attempts += 1,
                Err(error) => return Err(error.into()),
            }
        }
    }
    // A fence whose reply was lost to a leader change may still have
    // committed, so the new leader's committed fence answers the retry.
    let mut attempts = 0;
    let fence = loop {
        let node = leader(RangeId(2), None).await?;
        let ranges = &cluster.apis[node].ranges;
        let pair = MergePair {
            left: ranges.descriptor(ranges.first()).context("left descriptor")?,
            right: ranges
                .descriptors()
                .into_iter()
                .find(|d| d.id == RangeId(2))
                .context("right descriptor")?,
        };
        let source = ranges.get(RangeId(2)).context("right range")?;
        if let Some(fence) = source.state.read().await.topology.fence.clone() {
            break fence;
        }
        match source.runtime.propose(KvCommand::FenceMerge { pair }).await {
            Ok(KvApplyResult::MergeFenced(fence)) => break fence,
            Ok(_) => anyhow::bail!("merge fence was not committed"),
            Err(error) if moved(&error) && attempts < MOVES => attempts += 1,
            Err(error) => return Err(error.into()),
        }
    };
    let stopped = leader(lost, None).await?;
    cluster.kill(stopped);
    let recovered = leader(RangeId(2), Some(stopped)).await?;
    let source = cluster.apis[recovered].ranges.get(RangeId(2)).context("re-elected range")?;
    source.runtime.topology_barrier().await?;
    assert_eq!(source.state.read().await.topology.fence.as_ref(), Some(&fence));
    let tasks = cluster
        .apis
        .iter()
        .enumerate()
        .filter(|(node, _)| *node != stopped)
        .map(|(_, api)| {
            let ranges = api.ranges.clone();
            tokio::spawn(async move { crate::merge::run(&ranges, 512 * 1024 * 1024).await })
        })
        .collect::<Vec<_>>();
    let live_left = leader(RangeId(1), Some(stopped)).await?;
    let verified = async {
        let api = &cluster.apis[live_left];
        wait_for_generation(&api.ranges, 2).await?;
        assert_eq!(api.ranges.live().count(), 1);
        let result = api.range_at(range(b"a", b"zz", 0)).await?;
        assert_eq!(result.kvs.len(), 2);
        assert_eq!(result.kvs[0].value, b"left");
        assert_eq!(result.kvs[1].value, b"right");
        Ok::<_, anyhow::Error>(())
    }
    .await;
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    verified
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_splits_keep_every_acknowledged_value_readable() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut config = test_config(&root.path().join("node"));
    config.durability = crate::incarnation::Durability::Stable;
    config.run_store_dir = Some(root.path().join("runs"));
    config.online_merges = false;
    // Each record has eight live bytes. Two rounds leave four groups of 16.
    let threshold = 128;
    config.merge_split_bytes = Some(threshold);
    let ranges = Arc::new(Ranges::open(&config).await?);
    let driver = tokio::spawn({
        let ranges = ranges.clone();
        async move {
            futures_util::future::try_join_all(ranges.all().map(|r| r.runtime.clone().run())).await
        }
    });
    let catalog = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::meta::run(&ranges).await }
    });
    wait_for_generation(&ranges, 1).await?;
    wait_for_runtime_leader(&ranges.first().runtime).await?;
    let api = KvApi::new(ranges.clone());
    let keys: Vec<_> = (1_u32..=64).map(u32::to_be_bytes).collect();
    let success = keys.iter().rev().map(|key| put(key, key)).collect();
    assert!(api.txn_apply(TxnRequest { success, ..Default::default() }).await?.succeeded);
    let worker = tokio::spawn({
        let ranges = ranges.clone();
        async move { crate::merge::run(&ranges, threshold).await }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while ranges.descriptors().len() < 4 || ranges.live().count() < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("waiting for automatic splits")?;
    for group in ranges.live() {
        wait_for_runtime_leader(&group.runtime).await?;
    }
    let spans = ranges.descriptors();
    assert_eq!(spans.len(), 4);
    for (descriptor, key) in spans.iter().skip(1).zip(keys.iter().step_by(16).skip(1)) {
        assert_eq!(descriptor.span.start, *key);
    }
    for key in &keys {
        let reply = api.range_at(range(key, b"", 0)).await?;
        assert_eq!(reply.kvs.len(), 1);
        assert_eq!(reply.kvs[0].value, *key);
    }
    worker.abort();
    catalog.abort();
    let _ = worker.await;
    let _ = catalog.await;
    for group in ranges.all() {
        group.runtime.stop();
    }
    driver.await??;
    ranges.shutdown(&config).await?;
    Ok(())
}
