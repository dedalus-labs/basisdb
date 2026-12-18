//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Apply a committed merge and its combined durable checkpoint.

use connectrpc::ConnectError;
use dedalus_raft::SnapshotMeta;

use super::apply::Applier;
use super::{RuntimeError, runs};
use crate::command::{KvApplyResult, KvState};
use crate::topology::{MergeId, MergeInstall};

impl Applier {
    pub(super) fn install_retirement(
        &mut self,
        at: &SnapshotMeta,
        id: MergeId,
    ) -> Result<Result<KvApplyResult, ConnectError>, RuntimeError> {
        let mut state = self.state.blocking_write();
        if state.topology.retired == Some(id) {
            state.applied = at.index;
            return Ok(Ok(KvApplyResult::MergeReleased));
        }
        if state.topology.retired.is_some()
            || state.topology.fence.as_ref().is_none_or(|fence| fence.id != id)
        {
            state.applied = at.index;
            return Ok(Err(ConnectError::aborted("range has no matching merge fence")));
        }
        let runs = self.runs.as_mut().ok_or(RuntimeError::MissingRunCheckpoint)?;
        let revision = runs
            .engine
            .reader()
            .applied()
            .max(state.topology.revision)
            .checked_add(1)
            .ok_or(RuntimeError::MissingRunCheckpoint)?
            .max(at.index)
            .max(state.closed);
        let mut next = state.clone();
        next.topology.retired = Some(id);
        next.topology.retired_at = at.index;
        next.topology.revision = revision;
        next.applied = at.index;
        let checkpoint = runs::encode_checkpoint(at, &next)?;
        let empty = basisdb_storage::Span { start: Vec::new(), end: Some(Vec::new()) };
        runs::installed(
            self.executor
                .block_on(runs.engine.retain_checkpoint_span(&empty, revision, checkpoint)),
        )?;
        *state = next;
        Ok(Ok(KvApplyResult::MergeReleased))
    }

    pub(super) fn install_merge(
        &mut self,
        at: &SnapshotMeta,
        merge: &MergeInstall,
    ) -> Result<Result<KvApplyResult, ConnectError>, RuntimeError> {
        use crate::topology::MergeDecision;

        let mut state = self.state.blocking_write();
        let id = merge.fence.id;
        if let Some(decision) = state.topology.decisions.get(&id).cloned() {
            state.applied = at.index;
            return Ok(Ok(KvApplyResult::MergeOutcome(decision)));
        }
        if state.topology.blocks_changes() || state.write_fence.is_some() {
            state.applied = at.index;
            return Ok(Err(ConnectError::unavailable("range is fenced")));
        }
        if state.topology.preparing != Some(id) {
            state.applied = at.index;
            return Ok(Err(ConnectError::unavailable("range has not drained for this merge")));
        }
        let pair = &merge.fence.pair;
        let reject = |state: &mut KvState| {
            state.applied = at.index;
            state.topology.preparing = None;
            state.topology.decisions.insert(id, MergeDecision::Aborted);
            Ok(Ok(KvApplyResult::MergeOutcome(MergeDecision::Aborted)))
        };
        let Some(owner) = pair.merged() else { return reject(&mut state) };
        if self.shared.range != pair.left.id
            || id.right != pair.right.id
            || state.topology.unpublished.is_some()
            || state.topology.split.is_some()
            || state.topology.owner.as_ref().is_some_and(|descriptor| descriptor != &pair.left)
        {
            return reject(&mut state);
        }
        let Some(runs) = &mut self.runs else { return reject(&mut state) };
        let root =
            object_store::path::Path::from("ranges").join(id.right.to_string()).join("shared");
        let source = self.executor.block_on(runs.engine.shared_manifest(&root, merge.manifest))?;
        let (source_meta, source_state) = runs::decode_checkpoint(&source.checkpoint)?;
        if source_meta.index < id.fence_index
            || source_state.topology.fence.as_ref() != Some(&merge.fence)
            || source.applied != merge.fence.closed
        {
            return Err(RuntimeError::MissingRunCheckpoint);
        }
        if source.watermark != runs.engine.reader().watermark()
            || source_meta.configuration != at.configuration
            || at.configuration.is_joint()
            || !source_state.tables.is_empty()
            || !source_state.drained()
            || !state.drained()
            || (source_state.closed != 0 && state.closed <= source_state.closed)
        {
            return reject(&mut state);
        }
        if let Some(threshold) = self.config.merge_split_bytes {
            let left = self
                .executor
                .block_on(crate::merge::measure(&state.read_store(), &pair.left, threshold / 2))
                .map_err(RuntimeError::ApplyStorage)?
                .0;
            if (u128::from(left) + u128::from(merge.fence.live_bytes)) * 2 >= u128::from(threshold)
            {
                return reject(&mut state);
            }
        }

        let mut next = state.clone();
        for (id, record) in source_state.cross.requests {
            if next
                .cross
                .requests
                .get(&id)
                .is_none_or(|previous| previous.sequence < record.sequence)
            {
                next.cross.requests.insert(id, record);
            }
        }
        next.cross.inherited.extend(source_state.cross.inherited);
        for (txn, answer) in source_state.cross.decided {
            if let Some(existing) = next.cross.decided.get(&txn)
                && existing.decision != answer.decision
            {
                return Err(RuntimeError::MissingRunCheckpoint);
            }
            next.cross.inherited.insert((id.right.0, txn), answer);
        }
        for (id, session) in source_state.sessions {
            if !next.merge_session(id, session) {
                return reject(&mut state);
            }
        }
        for (id, decision) in source_state.topology.decisions {
            if next.topology.decisions.get(&id).is_some_and(|existing| *existing != decision) {
                return Err(RuntimeError::MissingRunCheckpoint);
            }
            next.topology.decisions.insert(id, decision);
        }
        let revision = next
            .topology
            .revision
            .max(source.applied)
            .max(runs.engine.reader().applied())
            .checked_add(1)
            .ok_or(RuntimeError::MissingRunCheckpoint)?
            .max(at.index)
            .max(state.closed);
        let decision = MergeDecision::Committed { index: at.index, pair: pair.clone() };
        next.topology.owner = Some(owner);
        next.topology.revision = revision;
        next.topology.unpublished = Some(id);
        next.topology.preparing = None;
        next.topology.decisions.insert(id, decision.clone());
        next.applied = at.index;
        let left = basisdb_storage::Span {
            start: pair.left.span.start.clone(),
            end: pair.left.span.end.clone(),
        };
        let right = basisdb_storage::Span {
            start: pair.right.span.start.clone(),
            end: pair.right.span.end.clone(),
        };
        let checkpoint = runs::encode_checkpoint(at, &next)?;
        runs::installed(self.executor.block_on(runs.engine.absorb_checkpoint(
            basisdb_storage::CheckpointMerge {
                left: &left,
                right: &right,
                source_root: &root,
                source_digest: merge.manifest,
                revision,
                state: checkpoint,
            },
        )))?;
        *state = next;
        Ok(Ok(KvApplyResult::MergeOutcome(decision)))
    }
}
