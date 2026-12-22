//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! On separate disks a snapshot reference alone cannot restore a follower.
//! The manifest commits to each run and the head of the application payload.
//! Authenticated objects are promoted one at a time before publishing the
//! manifest. No path from a peer is ever opened.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use basisdb_storage::{CheckpointFile, Corruption, Manifest, RunCheckpoint};
use fs_err::{self as fs, File};
use object_store::local::LocalFileSystem;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::{Incoming, SnapshotError, decode_file};
use crate::command::KvState;
use crate::store::sync_dir;

pub(super) const MAX_MARKER_BYTES: usize = 1 << 20;
const MAX_MANIFEST_BYTES: usize = 64 << 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Bundle {
    marker: usize,
    manifest: usize,
}

impl Bundle {
    pub(crate) const MAX_METADATA: u64 = (MAX_MANIFEST_BYTES + MAX_MARKER_BYTES) as u64;

    /// Read the very handle we send: a newer snapshot may replace its path.
    pub(crate) async fn files(
        file: &mut fs::tokio::File,
        root: &Path,
    ) -> Result<(Self, Vec<PathBuf>, Vec<u8>, Option<CheckpointFile>), SnapshotError> {
        let marker = length(file.metadata().await?.len(), MAX_MARKER_BYTES)?;
        let mut image = vec![0; marker];
        file.read_exact(&mut image).await?;
        file.rewind().await?;
        let (_, state) = decode_file(&image, file.path())?;
        let mut digest = state.snapshot_runs.ok_or(SnapshotError::StoreMismatch)?;
        let mut path = root.join(RunCheckpoint::manifest_path(&digest));
        let mut bytes = fs::tokio::read(&path).await?;
        let snapshot = RunCheckpoint::decode(&bytes, &digest)?;
        if !snapshot.checkpoint.is_empty() {
            let store = LocalFileSystem::new_with_prefix(root)
                .map_err(std::io::Error::other)?
                .with_fsync(true);
            digest = RunCheckpoint::publish_manifest(
                &store,
                &object_store::path::Path::default(),
                snapshot,
            )
            .await?;
            let end = image.len();
            image[end - 32..].copy_from_slice(&digest);
            path = root.join(RunCheckpoint::manifest_path(&digest));
            bytes = fs::tokio::read(&path).await?;
        }
        let manifest = length(bytes.len() as u64, MAX_MANIFEST_BYTES)?;
        let snapshot = RunCheckpoint::decode(&bytes, &digest)?;
        let mut files = vec![path];
        files.extend(
            snapshot.runs.iter().map(|run| root.join(RunCheckpoint::run_path(&run.sha256))),
        );
        Ok((Self { marker, manifest }, files, image, snapshot.checkpoint_file))
    }

    /// Only called after signature verification, under the replica's GC hold.
    /// Publish the manifest last, then leave just the marker for Raft.
    pub(crate) fn extract(&self, path: &Path, root: &Path) -> Result<KvState, SnapshotError> {
        if self.marker > MAX_MARKER_BYTES || self.manifest > MAX_MANIFEST_BYTES {
            return Err(SnapshotError::BundleSize);
        }
        let mut file = fs::OpenOptions::new().read(true).write(true).open(path)?;
        let mut image = vec![0; self.marker];
        file.read_exact(&mut image)?;
        let (_, state) = decode_file(&image, path)?;
        let digest = state.snapshot_runs.ok_or(SnapshotError::StoreMismatch)?;
        let mut bytes = vec![0; self.manifest];
        file.read_exact(&mut bytes)?;
        let manifest = RunCheckpoint::decode(&bytes, &digest)?;
        let total =
            manifest.runs.iter().try_fold((self.marker + self.manifest) as u64, |size, run| {
                size.checked_add(run.bytes).ok_or(SnapshotError::BundleSize)
            })?;
        if total != file.metadata()?.len() {
            return Err(SnapshotError::BundleSize);
        }
        let stage = Incoming(path.with_extension("part"), None);
        for run in manifest.runs {
            let target = root.join(RunCheckpoint::run_path(&run.sha256));
            publish(&mut file, run.bytes, &run.sha256, &stage, &target)?;
        }
        let target = root.join(RunCheckpoint::manifest_path(&digest));
        publish(&bytes[..], self.manifest as u64, &digest, &stage, &target)?;
        file.set_len(self.marker as u64)?;
        file.sync_all()?;
        Ok(state)
    }
}

pub(crate) struct ObjectReceiver {
    root: PathBuf,
    image: Vec<u8>,
    bytes: Vec<u8>,
    digest: [u8; 32],
    runs: std::collections::VecDeque<basisdb_storage::FileRef>,
    payload: Option<CheckpointFile>,
}

impl ObjectReceiver {
    pub(crate) fn new(bundle: &Bundle, path: &Path, root: &Path) -> Result<Self, SnapshotError> {
        if bundle.marker > MAX_MARKER_BYTES || bundle.manifest > MAX_MANIFEST_BYTES {
            return Err(SnapshotError::BundleSize);
        }
        let bytes = fs::read(path)?;
        if bytes.len() != bundle.marker + bundle.manifest {
            return Err(SnapshotError::BundleSize);
        }
        let (image, bytes) = bytes.split_at(bundle.marker);
        let (_, state) = decode_file(image, path)?;
        let digest = state.snapshot_runs.ok_or(SnapshotError::StoreMismatch)?;
        let Manifest { runs, checkpoint_file, .. } = RunCheckpoint::decode(bytes, &digest)?;
        Ok(Self {
            root: root.to_owned(),
            image: image.to_vec(),
            bytes: bytes.to_vec(),
            digest,
            runs: runs.into(),
            payload: checkpoint_file,
        })
    }

    pub(crate) fn pending(&self) -> bool {
        !self.runs.is_empty() || self.payload.as_ref().is_some_and(|file| file.bytes > 0)
    }

    pub(crate) fn promote(&mut self, path: &Path) -> Result<(), SnapshotError> {
        let target = if let Some(run) = self.runs.pop_front() {
            let mut file = File::open(path)?;
            if file.metadata()?.len() != run.bytes {
                return Err(SnapshotError::BundleSize);
            }
            let mut hash = Sha256::new();
            let mut buffer = vec![0; 64 * 1024];
            loop {
                let n = file.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                hash.update(&buffer[..n]);
            }
            if hash.finalize().as_slice() != run.sha256 {
                return Err(Corruption::FileDigest.into());
            }
            self.root.join(RunCheckpoint::run_path(&run.sha256))
        } else if let Some(file) = &mut self.payload {
            let target = self.root.join(RunCheckpoint::payload_path(&file.sha256));
            let bytes = fs::read(path)?;
            file.sha256 = RunCheckpoint::next_payload(&bytes, &file.sha256, &mut file.bytes)?;
            target
        } else {
            return Err(SnapshotError::BundleSize);
        };
        let parent = target.parent().ok_or(SnapshotError::BundleSize)?;
        super::create_dir(parent)?;
        match fs::hard_link(path, &target) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        fs::remove_file(path)?;
        sync_dir(parent)?;
        Ok(())
    }

    pub(crate) fn finish(self, incoming: &Path) -> Result<(), SnapshotError> {
        if self.pending() {
            return Err(SnapshotError::BundleSize);
        }
        let target = self.root.join(RunCheckpoint::manifest_path(&self.digest));
        let stage = Incoming(incoming.with_extension("part"), None);
        publish(&self.bytes[..], self.bytes.len() as u64, &self.digest, &stage, &target)?;
        let mut file = File::create(incoming)?;
        file.write_all(&self.image)?;
        file.sync_all()?;
        Ok(())
    }
}

fn length(bytes: u64, limit: usize) -> Result<usize, SnapshotError> {
    usize::try_from(bytes).ok().filter(|n| *n <= limit).ok_or(SnapshotError::BundleSize)
}

fn publish(
    reader: impl Read,
    length: u64,
    digest: &[u8; 32],
    stage: &Incoming,
    target: &Path,
) -> Result<(), SnapshotError> {
    let dir = target.parent().ok_or(SnapshotError::BundleSize)?;
    super::create_dir(dir)?;
    let mut out = File::create(stage.path())?;
    let mut source = reader.take(length);
    let mut buffer = vec![0; 64 * 1024];
    let mut hash = Sha256::new();
    while source.limit() > 0 {
        let n = source.read(&mut buffer)?;
        if n == 0 {
            return Err(SnapshotError::BundleSize);
        }
        hash.update(&buffer[..n]);
        out.write_all(&buffer[..n])?;
    }
    if hash.finalize().as_slice() != digest {
        return Err(Corruption::FileDigest.into());
    }
    out.sync_all()?;
    fs::rename(stage.path(), target)?;
    sync_dir(dir)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use anyhow::Result;
    use basisdb_mvcc::{Events, Op, Txn, Value};
    use basisdb_storage::{Engine, EngineOptions};
    use dedalus_raft::RaftNode;
    use object_store::local::LocalFileSystem;

    use super::*;
    use crate::incarnation::{MemberId, Slot};
    use crate::snapshot::{Image, write_temp};

    #[tokio::test]
    async fn publish_only_after_all_referenced_bytes_arrive_intact() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(temp.path())?);
        let mut engine = Engine::open(store, "replica".into(), EngineOptions::default()).await?;
        let txn = Txn {
            success: vec![Op::Put { key: b"k".to_vec(), value: Value::Bytes(vec![3; 4096]) }],
            ..Txn::default()
        };
        engine.apply(1, txn, Events::Skip).await?;
        engine.flush(1).await?;
        let digest = engine.capture_checkpoint()?.publish(&"source".into()).await?;

        let voter = MemberId::first(Slot(0)).node();
        let node = RaftNode::new(crate::raft_config(Slot(0)), &[voter]);
        let image = Image::reference(node.snapshot_meta().clone(), digest);
        let path = write_temp(temp.path(), &image)?;
        let mut marker = fs::tokio::File::open(&path).await?;
        let (bundle, objects, mut body, _) =
            Bundle::files(&mut marker, &temp.path().join("source")).await?;
        for object in objects {
            body.extend_from_slice(&fs::read(object)?);
        }
        let incoming = temp.path().join("incoming-1");
        let root = temp.path().join("receiver");
        let target = root.join(RunCheckpoint::manifest_path(&digest));
        fs::write(&incoming, &body[..body.len() - 1])?;
        assert!(matches!(bundle.extract(&incoming, &root), Err(SnapshotError::BundleSize)));
        let last = body.len() - 1;
        body[last] ^= 1;
        fs::write(&incoming, &body)?;
        assert!(matches!(
            bundle.extract(&incoming, &root),
            Err(SnapshotError::Corrupt(Corruption::FileDigest))
        ));
        assert!(!target.try_exists()?);
        assert!(!incoming.with_extension("part").try_exists()?);

        body[last] ^= 1;
        fs::write(&incoming, &body)?;
        assert_eq!(bundle.extract(&incoming, &root)?.snapshot_runs, Some(digest));
        assert_eq!(fs::read(incoming)?, fs::read(path)?);
        assert!(target.try_exists()?);
        Ok(())
    }
}
