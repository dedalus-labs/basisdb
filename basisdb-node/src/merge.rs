//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Drive merge decisions and retirement from applied Raft state.

use std::ops::Bound::{Excluded, Included, Unbounded};
use std::time::Duration;

use basisdb_storage::Snapshot;
use connectrpc::ConnectError;
use tokio::time::{self, MissedTickBehavior};

use crate::command::{KvApplyResult, KvCommand};
use crate::directory::Descriptor;
use crate::range::{Range, Ranges};
use crate::read_store::ReadStore;
use crate::topology::{MergeDecision, MergeFence, MergeInstall, MergePair};

pub(crate) async fn run(ranges: &Ranges, split_bytes: u64) {
    let mut ticks = time::interval(Duration::from_millis(100));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        if let Err(error) = ranges.start_children().await {
            tracing::warn!(%error, "opening split children will retry");
        }
        if let Err(error) = drive_splits(ranges, split_bytes).await {
            tracing::debug!(%error, "split preparation will retry");
        }
        for right in ranges.iter() {
            let state = right.state.read().await;
            let fence = state.topology.fence.clone();
            let retired = state.topology.retired_at;
            drop(state);
            if retired != 0 {
                if right.runtime.durable_snapshot_index() >= retired {
                    right.runtime.stop();
                    if let Some(fence) = fence
                        && let Err(error) = acknowledge_retirement(ranges, &fence).await
                    {
                        tracing::debug!(%error, range = %right.id, "merge retirement acknowledgment will retry");
                    }
                }
                continue;
            }
            if let Some(fence) = fence
                && let Err(error) = resolve(ranges, &right, &fence).await
            {
                tracing::debug!(%error, range = %right.id, "merge resolution will retry");
            }
        }
        if ranges.first().runtime.config().online_merges
            && let Err(error) = choose(ranges, split_bytes).await
        {
            tracing::debug!(%error, "merge candidate will retry");
        }
    }
}

async fn acknowledge_retirement(ranges: &Ranges, fence: &MergeFence) -> Result<(), ConnectError> {
    let left = ranges.for_key(&fence.pair.left.span.start)?;
    let pending = left.state.read().await.topology.unpublished;
    if left.runtime.progress().is_leader && pending == Some(fence.id) {
        left.runtime.propose(KvCommand::AcknowledgeMerge { id: fence.id }).await?;
    }
    Ok(())
}

async fn drive_splits(ranges: &Ranges, split_bytes: u64) -> Result<(), ConnectError> {
    let metadata_leader = ranges.meta().is_some_and(|meta| meta.runtime.progress().is_leader);
    for range in ranges.live() {
        let Some(descriptor) = ranges.descriptor(&range) else { continue };
        let state = range.state.read().await;
        let store = state.read_store();
        let eligible = !state.topology.blocks_changes()
            && state.topology.preparing.is_none()
            && state.write_fence.is_none()
            && state.topology.unpublished.is_none();
        let pending = state.topology.split.clone();
        drop(state);
        let leader = range.runtime.progress().is_leader;
        if let Some(split) = pending {
            if leader && split.children().is_some_and(|(left, _)| left == descriptor) {
                range.runtime.propose(KvCommand::AcknowledgeSplit { child: split.child }).await?;
            }
            continue;
        }
        if !eligible {
            continue;
        }
        let intent = crate::meta::split_intent(ranges, range.id).await?;
        if let Some(intent) = intent
            && intent.previous == descriptor
        {
            if leader {
                range.runtime.propose(KvCommand::SplitRange(intent)).await?;
            }
            continue;
        }
        if metadata_leader && store.bytes() > split_bytes {
            let (bytes, middle) = measure_for_split(&store, &descriptor, split_bytes).await?;
            if bytes > split_bytes
                && let Some(middle) = middle
            {
                crate::meta::schedule_split(ranges, descriptor, middle).await?;
            }
        }
    }
    Ok(())
}

async fn choose(ranges: &Ranges, split_bytes: u64) -> Result<(), ConnectError> {
    let descriptors = ranges.descriptors();
    for neighbors in descriptors.windows(2) {
        let [left, right] = neighbors else { continue };
        let (Some(l), Some(r)) = (ranges.get(left.id), ranges.get(right.id)) else { continue };
        if (!r.runtime.progress().is_leader && !l.runtime.progress().is_leader)
            || l.runtime.config().run_store_dir != r.runtime.config().run_store_dir
        {
            continue;
        }
        if crate::meta::split_intent(ranges, left.id).await?.is_some_and(|s| s.previous == *left)
            || crate::meta::split_intent(ranges, right.id)
                .await?
                .is_some_and(|s| s.previous == *right)
        {
            continue;
        }
        let lc = l.runtime.status().borrow().configuration.clone();
        let rc = r.runtime.status().borrow().configuration.clone();
        if lc.is_joint() || lc != rc {
            continue;
        }
        let a = l.state.read().await;
        let b = r.state.read().await;
        let reads_left = a.read_store();
        let reads_right = b.read_store();
        let eligible = a.drained()
            && b.drained()
            && !a.topology.blocks_changes()
            && !b.topology.blocks_changes()
            && a.topology.preparing.is_none()
            && b.topology.preparing.is_none()
            && a.topology.unpublished.is_none()
            && b.topology.unpublished.is_none()
            && a.topology.split.is_none()
            && b.topology.split.is_none()
            && a.write_fence.is_none()
            && b.write_fence.is_none()
            && b.tables.is_empty()
            && !b
                .sessions
                .keys()
                .any(|id| u32::try_from(*id).is_ok() && a.sessions.contains_key(id));
        drop(b);
        drop(a);
        if eligible {
            let limit = split_bytes / 2;
            let left_bytes = measure(&reads_left, left, limit).await?;
            let right_bytes = measure(&reads_right, right, limit).await?;
            if (u128::from(left_bytes) + u128::from(right_bytes)) * 2 >= u128::from(split_bytes) {
                continue;
            }
            let wa = reads_left.watermark();
            let wb = reads_right.watermark();
            if wa != wb {
                let lagging = if wa < wb { &l } else { &r };
                if lagging.runtime.progress().is_leader {
                    lagging
                        .runtime
                        .propose(KvCommand::AlignMergeWatermark { below: wa.max(wb) })
                        .await?;
                }
                continue;
            }
            if !r.runtime.progress().is_leader {
                continue;
            }
            let pair = MergePair { left: left.clone(), right: right.clone() };
            match r.runtime.propose(KvCommand::FenceMerge { pair }).await? {
                KvApplyResult::MergeFenced(fence) if fence.id.right == r.id => {}
                _ => return Err(ConnectError::internal("merge fence command result mismatch")),
            }
            break;
        }
    }
    Ok(())
}

/// Count live keys and values in their owned slice. Immutable runs inherited
/// from a split can name bytes outside that slice, and deletes leave retained
/// history behind. Neither should decide the next topology change.
pub(crate) async fn measure(
    store: &ReadStore,
    descriptor: &Descriptor,
    limit: u64,
) -> Result<u64, ConnectError> {
    Ok(scan_live(store, descriptor, limit, false).await?.0)
}

pub(crate) async fn measure_for_split(
    store: &ReadStore,
    descriptor: &Descriptor,
    limit: u64,
) -> Result<(u64, Option<Vec<u8>>), ConnectError> {
    scan_live(store, descriptor, limit, true).await
}

async fn scan_live(
    store: &ReadStore,
    descriptor: &Descriptor,
    limit: u64,
    find_median: bool,
) -> Result<(u64, Option<Vec<u8>>), ConnectError> {
    let pin = store.pin(store.applied()).map_err(crate::command::storage_error)?;
    let mut bounds = (
        Included(descriptor.span.start.clone()),
        descriptor.span.end.clone().map_or(Unbounded, Excluded),
    );
    let mut bytes = 0_u64;
    let mut count = 0_usize;
    let start = bounds.0.clone();
    loop {
        let page = pin.scan(&bounds, 128).await.map_err(crate::command::storage_error)?;
        for entry in page.kvs {
            let size = entry.key.len().saturating_add(entry.record.value.payload_bytes());
            bytes = bytes.saturating_add(size as u64);
            count += 1;
            bounds.0 = Excluded(entry.key);
        }
        if !page.more || (!find_median && bytes > limit) {
            break;
        }
    }
    if !find_median || count < 2 || bytes <= limit {
        return Ok((bytes, None));
    }
    // Reuse the same snapshot so concurrent writes cannot shift the median.
    // Only one page of keys and values needs to be resident at a time.
    bounds.0 = start;
    let mut offset = count / 2;
    loop {
        let mut page = pin.scan(&bounds, 128).await.map_err(crate::command::storage_error)?;
        if offset < page.kvs.len() {
            return Ok((bytes, Some(page.kvs.swap_remove(offset).key)));
        }
        offset -= page.kvs.len();
        let last = page.kvs.pop().ok_or_else(|| ConnectError::internal("missing split median"))?;
        bounds.0 = Excluded(last.key);
    }
}

pub(crate) async fn resolve(
    ranges: &Ranges,
    right: &Range,
    fence: &MergeFence,
) -> Result<(), ConnectError> {
    let original = ranges.get(fence.pair.left.id);
    let successor = ranges.for_key(&fence.pair.left.span.start).ok();
    let Some(left) = successor.or(original) else { return Ok(()) };
    let state = left.state.read().await;
    let decision = state.topology.decisions.get(&fence.id).cloned();
    let preparing = state.topology.preparing;
    let drained = state.drained();
    drop(state);
    match decision {
        None if left.runtime.progress().is_leader => {
            // A vote can land on the left between selection and the right
            // fence. Recovery may need to close a timestamp past that fence.
            // Release via the durable abort decision instead of waiting on it.
            if left.id != fence.pair.left.id || !drained {
                left.runtime.propose(KvCommand::AbortMerge { id: fence.id }).await?;
                return Ok(());
            }
            let Some(manifest) = snapshot(right, fence).await? else { return Ok(()) };
            if preparing != Some(fence.id)
                && !matches!(
                    left.runtime.propose(KvCommand::PrepareMerge(fence.clone())).await?,
                    KvApplyResult::MergeReleased
                )
            {
                return Ok(());
            }
            match left
                .runtime
                .propose(KvCommand::InstallMerge(MergeInstall { fence: fence.clone(), manifest }))
                .await?
            {
                KvApplyResult::MergeOutcome(outcome) => {
                    tracing::debug!(range = %left.id, ?outcome, "merge decision committed");
                }
                _ => return Err(ConnectError::internal("merge decision command result mismatch")),
            }
        }
        Some(MergeDecision::Aborted) if right.runtime.progress().is_leader => {
            right.runtime.propose(KvCommand::ReleaseMerge { id: fence.id }).await?;
        }
        Some(MergeDecision::Committed { index, pair }) => {
            if !crate::meta::merge_is_published(ranges, &pair).await? {
                return Ok(());
            }
            if right.runtime.progress().is_leader && replicated(&left, fence, index).await? {
                right.runtime.propose(KvCommand::RetireMerge { id: fence.id }).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

async fn snapshot(right: &Range, fence: &MergeFence) -> Result<Option<[u8; 32]>, ConnectError> {
    let dir = right.runtime.config().snapshot_dir();
    let at = fence.id.fence_index;
    tokio::task::spawn_blocking(move || match crate::snapshot::read(&dir) {
        Ok(Some((meta, state))) if meta.index >= at => Ok(state.snapshot_runs),
        Ok(_) => Ok(None),
        Err(error) => Err(ConnectError::unavailable(error.to_string())),
    })
    .await
    .map_err(|error| ConnectError::internal(error.to_string()))?
}

async fn replicated(left: &Range, fence: &MergeFence, index: u64) -> Result<bool, ConnectError> {
    let directory =
        left.runtime.config().run_store_dir.as_deref().ok_or_else(|| {
            ConnectError::failed_precondition("merge requires a shared run store")
        })?;
    let configuration = left.runtime.status().borrow().configuration.clone();
    for member in configuration.voters().chain(configuration.learners()) {
        if !crate::runtime::runs::persisted_merge(
            directory,
            left.id,
            fence.pair.left.id,
            member,
            fence.id,
            index,
        )
        .await
        .map_err(|error| ConnectError::unavailable(error.to_string()))?
        {
            return Ok(false);
        }
    }
    Ok(left.runtime.status().borrow().configuration == configuration)
}
