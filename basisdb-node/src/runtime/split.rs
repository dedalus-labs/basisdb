//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Install a split's child before committing the shortened parent manifest.

use std::path::Path;

use connectrpc::ConnectError;
use dedalus_raft::SnapshotMeta;

use super::apply::Applier;
use super::{RuntimeError, runs};
use crate::command::KvApplyResult;
use crate::directory::Descriptor;
use crate::snapshot::{self, Image, SnapshotError};
use crate::store::sync_dir;
use crate::topology::Split;

impl Applier {
    pub(super) fn install_split(
        &mut self,
        before: &SnapshotMeta,
        at: &SnapshotMeta,
        split: Split,
    ) -> Result<Result<KvApplyResult, ConnectError>, RuntimeError> {
        let mut state = self.state.blocking_write();
        if state.topology.split.as_ref() == Some(&split) {
            state.applied = at.index;
            return Ok(Ok(KvApplyResult::MergeReleased));
        }
        let reject = |state: &mut crate::command::KvState| {
            state.applied = at.index;
            Ok(Err(ConnectError::aborted("range is ineligible to split")))
        };
        let Some((left, right)) = split.children() else { return reject(&mut state) };
        if split.previous.id != self.shared.range
            || state.topology.blocks_changes()
            || state.topology.preparing.is_some()
            || state.topology.unpublished.is_some()
            || state.topology.split.is_some()
            || state.write_fence.is_some()
            || at.configuration.is_joint()
            || state.topology.owner.as_ref().is_some_and(|owner| owner != &split.previous)
        {
            return reject(&mut state);
        }
        let Some(runs) = &mut self.runs else { return reject(&mut state) };
        self.executor.block_on(runs.flush_at(before, &state))?;
        let revision = state.topology.revision.max(runs.engine.reader().applied());
        let next_revision =
            revision.checked_add(1).ok_or(RuntimeError::MissingRunCheckpoint)?.max(at.index);
        let member = self.config.consensus.id;
        if at.configuration.is_member(member) {
            let mut child = state.clone();
            child.applied = 1;
            child.topology.owner = Some(right.clone());
            child.topology.revision = revision.max(1);
            child.tables.clear();
            let child_meta =
                SnapshotMeta { index: 1, term: 1, configuration: at.configuration.clone() };
            let child_root =
                object_store::path::Path::from("ranges").join(right.id.to_string()).join("shared");
            let checkpoint = runs
                .engine
                .capture_checkpoint()?
                .restrict_to(&span(&right))
                .with_state(runs::encode_checkpoint(&child_meta, &child)?);
            let digest = self.executor.block_on(checkpoint.publish(&child_root))?;
            let ranges_dir = Path::new(self.config.storage.data_dir.as_str())
                .parent()
                .ok_or(RuntimeError::MissingRunCheckpoint)?;
            save_child(&ranges_dir.join(right.id.to_string()), &right, child_meta, digest)?;
        }
        let mut next = state.clone();
        next.applied = at.index;
        next.topology.owner = Some(left.clone());
        next.topology.revision = next_revision;
        next.topology.split = Some(split);
        let checkpoint = runs::encode_checkpoint(at, &next)?;
        runs::installed(self.executor.block_on(runs.engine.retain_checkpoint_span(
            &span(&left),
            next_revision,
            checkpoint,
        )))?;
        *state = next;
        state.changes.topology_changed();
        Ok(Ok(KvApplyResult::MergeReleased))
    }
}

fn span(descriptor: &Descriptor) -> basisdb_storage::Span {
    basisdb_storage::Span { start: descriptor.span.start.clone(), end: descriptor.span.end.clone() }
}

fn save_child(
    home: &Path,
    descriptor: &Descriptor,
    meta: SnapshotMeta,
    digest: [u8; 32],
) -> Result<(), RuntimeError> {
    let _lock = lock_child(home)?;
    let file = home.join(crate::range::CHILD_DESCRIPTOR);
    if file.exists() {
        return Ok(());
    }
    let directory = home.join("snapshot");
    if snapshot::read(&directory)?.is_none() {
        let file = snapshot::write_temp(&directory, &Image::reference(meta, digest))?;
        snapshot::place(&directory, &file)?;
        sync_dir(&directory).map_err(SnapshotError::Io)?;
    }
    write_descriptor_marker(home, descriptor)
}

pub(crate) fn save_descriptor_marker(
    home: &Path,
    descriptor: &Descriptor,
) -> Result<(), RuntimeError> {
    let _lock = lock_child(home)?;
    write_descriptor_marker(home, descriptor)
}

fn lock_child(home: &Path) -> Result<fs_err::File, SnapshotError> {
    fs_err::create_dir_all(home)?;
    let file = fs_err::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(home.join("child-init.lock"))?;
    file.lock()?;
    Ok(file)
}

fn write_descriptor_marker(home: &Path, descriptor: &Descriptor) -> Result<(), RuntimeError> {
    let file = home.join(crate::range::CHILD_DESCRIPTOR);
    if file.exists() {
        let bytes = fs_err::read(file).map_err(SnapshotError::Io)?;
        let previous: Descriptor =
            postcard::from_bytes(&bytes).map_err(RuntimeError::RunCheckpointCodec)?;
        if previous != *descriptor {
            return Err(RuntimeError::MissingRunCheckpoint);
        }
        return Ok(());
    }
    let temporary = file.with_extension("tmp");
    let bytes = postcard::to_stdvec(descriptor).map_err(RuntimeError::RunCheckpointCodec)?;
    fs_err::write(&temporary, bytes).map_err(SnapshotError::Io)?;
    fs_err::File::open(&temporary).and_then(|file| file.sync_all()).map_err(SnapshotError::Io)?;
    fs_err::rename(temporary, file).map_err(SnapshotError::Io)?;
    sync_dir(home).map_err(SnapshotError::Io)?;
    if let Some(parent) = home.parent() {
        sync_dir(parent).map_err(SnapshotError::Io)?;
    }
    Ok(())
}
