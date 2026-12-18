//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Shared snapshots name immutable objects by SHA-256.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures_util::TryStreamExt;
use object_store::path::Path;
use object_store::{CopyMode, CopyOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sha2::{Digest, Sha256};

use crate::engine::{Engine, RUNS, Shared, join_path};
use crate::error::{Corruption, Error};
use crate::manifest::Manifest;
use crate::read::View;
use crate::run::Run;
use crate::span::Span;

const SNAPSHOTS: &str = "snapshots";

/// A durable manifest and the run handles it needs while publishing.
#[derive(Debug)]
pub struct RunCheckpoint {
    shared: Arc<Shared>,
    runs: Vec<Arc<Run>>,
    manifest: Manifest,
}

/// The committed positions and spans of a checkpoint handoff.
pub struct CheckpointMerge<'a> {
    pub left: &'a Span,
    pub right: &'a Span,
    pub source_root: &'a Path,
    pub source_digest: [u8; 32],
    pub revision: crate::Revision,
    pub state: Vec<u8>,
}

impl Engine {
    /// Read a shared manifest and verify that its contents match its digest.
    pub async fn shared_manifest(
        &self,
        shared_root: &Path,
        digest: [u8; 32],
    ) -> Result<Manifest, Error> {
        read_manifest(&*self.shared.store, shared_root, digest).await
    }

    /// Pin the durable state while newer revisions continue applying.
    pub fn capture_checkpoint(&self) -> Result<RunCheckpoint, Error> {
        self.check_writer()?;
        Ok(RunCheckpoint {
            shared: self.shared.clone(),
            runs: self.shared.view().runs.clone(),
            manifest: self.manifest.clone(),
        })
    }

    /// Install a shared snapshot in this replica's private root on the same
    /// object store. Raft must first approve the snapshot's log position.
    pub async fn restore_checkpoint(
        &mut self,
        shared_root: &Path,
        digest: [u8; 32],
    ) -> Result<(), Error> {
        self.check_writer()?;
        let mut next = self.shared_manifest(shared_root, digest).await?;
        if next.applied < self.reader().applied() || next.watermark < self.reader().watermark() {
            return Err(Error::StaleCheckpoint);
        }
        next.sequence = self.manifest.sequence + 1;
        let runs = self.stage_runs(shared_root, next.sequence, &mut next.runs).await?;
        let prior = self.shared.view();
        self.commit(next).await?;
        self.frozen = None;
        self.retired.extend(prior.runs.iter().cloned());
        self.shared.watermark.store(self.manifest.watermark, Ordering::Release);
        self.shared.publish_view(View { memtables: vec![Arc::default()], runs });
        self.shared.applied.store(self.manifest.applied, Ordering::Release);
        self.prune_manifests().await
    }

    /// Absorb a verified, fenced snapshot of the adjacent right span at a
    /// committed revision. Existing read pins retain their original view.
    ///
    /// The caller supplies a common revision domain, validates the source
    /// fence, and keeps the source snapshot reachable until the swap commits.
    pub async fn absorb_checkpoint(&mut self, merge: CheckpointMerge<'_>) -> Result<(), Error> {
        self.check_writer()?;
        let source = self.shared_manifest(merge.source_root, merge.source_digest).await?;
        let local = &self.manifest;
        if self.frozen.is_some()
            || local.applied != self.reader().applied()
            || local.watermark != self.reader().watermark()
        {
            return Err(Error::MergeUnflushed);
        }
        if merge.revision <= local.applied.max(source.applied) {
            return Err(Error::MergeRevision);
        }
        if local.watermark != source.watermark {
            return Err(Error::MergeWatermark);
        }
        if merge.left.end.as_deref() != Some(merge.right.start.as_slice())
            || merge.left.is_empty()
            || merge.right.is_empty()
            || !local.runs.iter().all(|file| file.keys.intersect(merge.left) == file.keys)
            || !source.runs.iter().all(|file| file.keys.intersect(merge.right) == file.keys)
        {
            return Err(Error::MergeSpans);
        }

        let mut next = Manifest {
            sequence: local.sequence + 1,
            applied: merge.revision,
            checkpoint: Arc::from(merge.state),
            ..local.clone()
        };
        let mut added = source.runs;
        let right_runs = self.stage_runs(merge.source_root, next.sequence, &mut added).await?;
        next.runs.extend(added);
        let before = self.shared.view();
        // The spans are disjoint, so concatenation preserves newest-first
        // order among the runs covering each key.
        let mut runs = before.runs.clone();
        runs.extend(right_runs);
        self.commit(next).await?;
        self.shared.publish_view(View { memtables: before.memtables.clone(), runs });
        self.shared.applied.store(merge.revision, Ordering::Release);
        self.prune_manifests().await
    }

    /// Replace this replica's current view by a slice of its durable runs.
    /// Publish the other slice's initial checkpoint before calling this. An
    /// empty span drops the runs while preserving the terminal checkpoint.
    pub async fn retain_checkpoint_span(
        &mut self,
        span: &Span,
        revision: crate::Revision,
        state: Vec<u8>,
    ) -> Result<(), Error> {
        self.check_writer()?;
        if self.frozen.is_some()
            || self.manifest.applied != self.reader().applied()
            || self.manifest.watermark != self.reader().watermark()
        {
            return Err(Error::MergeUnflushed);
        }
        if revision <= self.manifest.applied {
            return Err(Error::MergeRevision);
        }
        let saved = self.capture_checkpoint()?.restrict_to(span);
        let next = Manifest {
            sequence: self.manifest.sequence + 1,
            applied: revision,
            checkpoint: Arc::from(state),
            ..saved.manifest
        };
        let prior = self.shared.view();
        let runs = next
            .runs
            .iter()
            .map(|file| {
                Arc::new(Run::lazy(
                    self.shared.claim_id(),
                    file.clone(),
                    &self.shared.root,
                    self.shared.store.clone(),
                    self.shared.cache.clone(),
                ))
            })
            .collect();
        self.commit(next).await?;
        self.retired.extend(prior.runs.iter().cloned());
        self.shared.publish_view(View { memtables: prior.memtables.clone(), runs });
        self.shared.applied.store(revision, Ordering::Release);
        self.prune_manifests().await
    }

    async fn stage_runs(
        &self,
        shared_root: &Path,
        sequence: u64,
        files: &mut [crate::FileRef],
    ) -> Result<Vec<Arc<Run>>, Error> {
        let store = &*self.shared.store;
        let mut runs = Vec::with_capacity(files.len());
        for (position, file) in files.iter_mut().enumerate() {
            let source = join_path(shared_root, &shared_run(&file.sha256));
            file.location =
                format!("{RUNS}/snapshot-{sequence:020}-{position}-{}", hex(&file.sha256));
            let target = join_path(&self.shared.root, &file.location);
            copy_once(store, &source, &target).await?;
            runs.push(Arc::new(Run::lazy(
                self.shared.claim_id(),
                file.clone(),
                &self.shared.root,
                self.shared.store.clone(),
                self.shared.cache.clone(),
            )));
        }
        Ok(runs)
    }
}

impl RunCheckpoint {
    /// Use the inherited runs with a range's own control checkpoint.
    #[must_use]
    pub fn with_state(mut self, state: Vec<u8>) -> Self {
        self.manifest.checkpoint = Arc::from(state);
        self
    }

    /// Keep only references intersecting `span`, clipping them to it.
    ///
    /// The run bytes and checkpoint payload stay unchanged. The caller
    /// supplies the owning range's Raft state when bootstrapping a child
    /// and must use readers that enforce reference spans.
    #[must_use]
    pub fn restrict_to(mut self, span: &Span) -> Self {
        let (files, runs) = std::mem::take(&mut self.manifest.runs)
            .into_iter()
            .zip(self.runs)
            .filter_map(|(mut file, run)| {
                file.keys = file.keys.intersect(span);
                (!file.keys.is_empty()).then_some((file, run))
            })
            .unzip();
        self.manifest.runs = files;
        self.runs = runs;
        self
    }

    /// Collect shared objects unreachable from protected snapshots. The caller
    /// must exclude concurrent publication, restore, and changes to protection.
    pub async fn collect_shared(
        &self,
        shared_root: &Path,
        protected: &[[u8; 32]],
    ) -> Result<(), Error> {
        let store = &*self.shared.store;
        let mut live = HashSet::new();
        for digest in protected {
            let path = shared_root.clone().join(SNAPSHOTS).join(hex(digest));
            let got = store.get(&path).await.map_err(|error| Error::store(&path, error))?;
            let bytes = got.bytes().await.map_err(|error| Error::store(&path, error))?;
            if Sha256::digest(&bytes).as_slice() != digest {
                return Err(Error::corrupt(&path, Corruption::FileDigest));
            }
            let manifest =
                Manifest::decode(&bytes).map_err(|reason| Error::corrupt(&path, reason))?;
            live.insert(path);
            live.extend(
                manifest.runs.iter().map(|file| join_path(shared_root, &shared_run(&file.sha256))),
            );
        }
        for directory in [SNAPSHOTS, RUNS] {
            let prefix = shared_root.clone().join(directory);
            let objects: Vec<_> = store
                .list(Some(&prefix))
                .try_collect()
                .await
                .map_err(|error| Error::store(&prefix, error))?;
            for object in objects {
                if !live.contains(&object.location) {
                    crate::engine::delete(store, &object.location).await?;
                }
            }
        }
        Ok(())
    }

    /// Copy runs to a shared root disjoint from every replica's private root,
    /// then publish the manifest. The returned digest addresses the manifest.
    pub async fn publish(&self, shared_root: &Path) -> Result<[u8; 32], Error> {
        let store = &*self.shared.store;
        let mut manifest = self.manifest.clone();
        for (file, run) in manifest.runs.iter_mut().zip(&self.runs) {
            file.location = shared_run(&file.sha256);
            let target = join_path(shared_root, &file.location);
            copy_once(store, run.location(), &target).await?;
        }
        let bytes = manifest.encode();
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        let path = shared_root.clone().join(SNAPSHOTS).join(hex(&digest));
        let options = PutOptions { mode: PutMode::Create, ..PutOptions::default() };
        match store.put_opts(&path, bytes.into(), options).await {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(digest),
            Err(error) => Err(Error::store(&path, error)),
        }
    }
}

async fn copy_once(store: &dyn ObjectStore, source: &Path, target: &Path) -> Result<(), Error> {
    let options = CopyOptions { mode: CopyMode::Create, ..CopyOptions::default() };
    match store.copy_opts(source, target, options).await {
        Ok(()) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
        Err(error) => Err(Error::store(target, error)),
    }
}

async fn read_manifest(
    store: &dyn ObjectStore,
    shared_root: &Path,
    digest: [u8; 32],
) -> Result<Manifest, Error> {
    let path = shared_root.clone().join(SNAPSHOTS).join(hex(&digest));
    let got = store.get(&path).await.map_err(|error| Error::store(&path, error))?;
    let bytes = got.bytes().await.map_err(|error| Error::store(&path, error))?;
    if Sha256::digest(&bytes).as_slice() != digest {
        return Err(Error::corrupt(&path, Corruption::FileDigest));
    }
    Manifest::decode(&bytes).map_err(|reason| Error::corrupt(&path, reason))
}

fn shared_run(digest: &[u8; 32]) -> String {
    format!("{RUNS}/{}", hex(digest))
}

fn hex(digest: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(64);
    for byte in digest {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 15)]));
    }
    output
}

#[cfg(test)]
mod tests {
    use basisdb_mvcc::{Events, Op, Txn, Value};
    use object_store::memory::InMemory;

    use super::*;
    use crate::EngineOptions;

    #[tokio::test]
    async fn compacting_one_reference_to_a_shared_run_preserves_the_other() -> Result<(), Error> {
        let store = Arc::new(InMemory::new());
        let open = |name: &'static str| {
            Engine::open(store.clone(), Path::from(name), EngineOptions::default())
        };
        let mut parent = open("parent").await?;
        let put = |keys: &[&[u8]]| Txn {
            compares: Vec::new(),
            success: keys
                .iter()
                .map(|key| Op::Put { key: key.to_vec(), value: Value::Bytes(key.to_vec()) })
                .collect(),
            failure: Vec::new(),
        };
        parent.apply(1, put(&[b"a", b"z"]), Events::Skip).await?;
        parent.apply_range_tombstone(2, Span::all())?;
        parent.apply(3, put(&[b"z"]), Events::Skip).await?;
        parent.flush(3).await?;

        let left = Span { start: Vec::new(), end: Some(b"m".to_vec()) };
        let right = Span { start: b"m".to_vec(), end: None };
        let shared = Path::from("shared");
        let left_digest = parent.capture_checkpoint()?.restrict_to(&left).publish(&shared).await?;
        let right_digest =
            parent.capture_checkpoint()?.restrict_to(&right).publish(&shared).await?;
        let mut merged = open("merged").await?;
        merged.restore_checkpoint(&shared, left_digest).await?;
        let before = merged.reader().pin(3)?;
        merged
            .absorb_checkpoint(CheckpointMerge {
                left: &left,
                right: &right,
                source_root: &shared,
                source_digest: right_digest,
                revision: 4,
                state: b"merged".to_vec(),
            })
            .await?;
        assert!(before.get(b"z").await?.is_none());
        assert_eq!(merged.reader().applied(), 4);
        let right_file = merged.manifest().runs[1].clone();
        assert_eq!(merged.manifest().runs[0].sha256, right_file.sha256);
        assert_eq!(merged.manifest().runs[0].log_span, right_file.log_span);

        merged.compact_runs(0..1).await?;
        drop(merged);
        let merged = open("merged").await?;
        assert_eq!(&*merged.manifest().checkpoint, b"merged");
        assert_eq!(merged.manifest().runs.last(), Some(&right_file));
        let full = Span::all();
        for at in 1..=3 {
            let expected = parent.reader().scan(&full, at, 10).await?;
            assert_eq!(merged.reader().scan(&full, at, 10).await?.kvs, expected.kvs);
            assert_eq!(merged.reader().get(b"z", at).await?, parent.reader().get(b"z", at).await?);
        }
        assert_eq!(
            merged.reader().events(&full, 1..=3).await?,
            parent.reader().events(&full, 1..=3).await?
        );
        Ok(())
    }
}
