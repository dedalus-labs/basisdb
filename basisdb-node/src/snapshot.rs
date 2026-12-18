//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! State-machine snapshot file.
//!
//! `snapshot/current` holds, in postcard, the length of the Raft position the
//! state covers as four little-endian bytes, that position, the store's
//! watermark and version, the `KvState` without its store, and then every
//! store version a read at or above the watermark can see, each behind a 1
//! byte, ending in a 0 byte. Equal histories give equal bytes. A write lands
//! under a temporary name and is renamed into place, so `current` is always a
//! complete snapshot. A snapshot received from the leader lands in `incoming`
//! in the same format.

use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use basisdb_mvcc::{Exported, SharedPin, Store, Version, VersionError};
use dedalus_raft::SnapshotMeta;
use fs_err::{self as fs, File};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::command::KvState;
use crate::store::sync_dir;

const CURRENT_FILE: &str = "current";
const TEMP_FILE: &str = "current.tmp";
const INCOMING_FILE: &str = "incoming";
const VERSION_TAG: u8 = 1;
const RUNS_TAG: u8 = 2;
const CLOSED_TAG: u8 = 5;
const CROSS_RANGE_TAG: u8 = 6;
const FENCE_TAG: u8 = 3;
const TOPOLOGY_TAG: u8 = 4;
const END_TAG: u8 = 0;
const META_LEN_BYTES: usize = 4;

#[derive(Debug, Error)]
pub(crate) enum SnapshotError {
    #[error("snapshot file I/O failed")]
    Io(#[from] io::Error),
    #[error("failed to encode the snapshot")]
    Encode(#[source] postcard::Error),
    #[error("snapshot {path} could not be decoded")]
    Decode {
        path: PathBuf,
        #[source]
        source: postcard::Error,
    },
    #[error("snapshot {path} ends before its last store version")]
    Truncated { path: PathBuf },
    #[error("snapshot {path} has an invalid sorted-run checkpoint reference")]
    RunReference { path: PathBuf },
    #[error("the snapshot storage type does not match the configured store")]
    StoreMismatch,
    #[error(transparent)]
    Import(#[from] basisdb_mvcc::ImportError),
    #[error("the store cannot pin its watermark for a snapshot")]
    Pin(#[from] VersionError),
}

/// What precedes the state: the store's floor and the version it is exported through.
#[derive(Serialize, Deserialize)]
struct StoreHead {
    watermark: Version,
    applied: Version,
}

/// Write this image to the temporary file and sync it, for `place` to rename into place
/// (§5.1.3: write a temporary file, flush it, then rename it, so no server loads a partial
/// snapshot). Only the image writer writes the temporary file.
pub(crate) fn write_temp(dir: &Path, image: &Image) -> Result<PathBuf, SnapshotError> {
    let dir = create_dir(dir)?;
    let temp = dir.join(TEMP_FILE);
    let mut writer = BufWriter::new(File::create(&temp)?);
    let meta = postcard::to_stdvec(&image.meta).map_err(SnapshotError::Encode)?;
    let meta_len =
        u32::try_from(meta.len()).map_err(|_| io::Error::other("snapshot meta over 4 GiB"))?;
    writer.write_all(&meta_len.to_le_bytes())?;
    writer.write_all(&meta)?;
    match &image.contents {
        Contents::Memory { state, pin, through } => {
            let head = StoreHead { watermark: pin.version(), applied: *through };
            write_versions(&mut writer, &head, state, pin.export(*through))?;
        }
        Contents::Timestamped { state, head, versions } => {
            write_versions(&mut writer, head, state, versions.iter().cloned())?;
        }
        Contents::Runs(digest) => {
            let head = StoreHead { watermark: 0, applied: 0 };
            writer.write_all(&encode_state(&head, &KvState::default())?)?;
            writer.write_all(&[RUNS_TAG])?;
            writer.write_all(digest)?;
        }
    }
    let file = writer.into_inner().map_err(io::IntoInnerError::into_error)?;
    file.sync_all()?;
    Ok(temp)
}

fn encode_state(head: &StoreHead, state: &KvState) -> Result<Vec<u8>, SnapshotError> {
    let encoded = postcard::to_stdvec(head).map_err(SnapshotError::Encode)?;
    let encoded = postcard::to_extend(state, encoded).map_err(SnapshotError::Encode)?;
    extend_closed(state, encoded).map_err(SnapshotError::Encode)
}

pub(crate) fn extend_closed(
    state: &KvState,
    mut encoded: Vec<u8>,
) -> Result<Vec<u8>, postcard::Error> {
    if state.closed != 0 {
        encoded.push(CROSS_RANGE_TAG);
        return postcard::to_extend(&(state.closed, &state.cross), encoded);
    }
    Ok(encoded)
}

pub(crate) fn read_closed<'a>(
    state: &mut KvState,
    bytes: &'a [u8],
) -> Result<&'a [u8], postcard::Error> {
    if let Some((&tag @ (CLOSED_TAG | CROSS_RANGE_TAG), payload)) = bytes.split_first() {
        let (revision, rest) = if tag == CROSS_RANGE_TAG {
            let ((revision, cross), rest) = postcard::take_from_bytes(payload)?;
            state.cross = cross;
            (revision, rest)
        } else {
            let (revision, rest) = postcard::take_from_bytes(payload)?;
            state
                .cross
                .admitted
                .close(revision)
                .map_err(|_| postcard::Error::DeserializeBadEncoding)?;
            (revision, rest)
        };
        if revision == 0 || revision > crate::clock::MAX_REVISION {
            return Err(postcard::Error::DeserializeBadEncoding);
        }
        if state.cross.admitted.closed() != revision {
            return Err(postcard::Error::DeserializeBadEncoding);
        }
        state.closed = revision;
        return Ok(rest);
    }
    Ok(bytes)
}

fn write_versions(
    writer: &mut BufWriter<File>,
    head: &StoreHead,
    state: &KvState,
    versions: impl IntoIterator<Item = Exported>,
) -> Result<(), SnapshotError> {
    // Encoding into a buffer, not the writer, because writing a value to an
    // io::Write flushes it, a syscall for every version.
    let mut encoded = encode_state(head, state)?;
    writer.write_all(&encoded)?;
    for version in versions {
        encoded.clear();
        encoded.push(VERSION_TAG);
        encoded = postcard::to_extend(&version, encoded).map_err(SnapshotError::Encode)?;
        writer.write_all(&encoded)?;
    }
    if let Some(fence) = state.write_fence {
        writer.write_all(&[FENCE_TAG])?;
        writer.write_all(&postcard::to_stdvec(&fence).map_err(SnapshotError::Encode)?)?;
    }
    if state.topology != crate::topology::Topology::default() {
        writer.write_all(&[TOPOLOGY_TAG])?;
        writer.write_all(&postcard::to_stdvec(&state.topology).map_err(SnapshotError::Encode)?)?;
    }
    writer.write_all(&[END_TAG])?;
    Ok(())
}

/// Make a synced snapshot file `dir/current`. The caller syncs `dir` to make it durable.
pub(crate) fn place(dir: &Path, file: &Path) -> Result<(), SnapshotError> {
    Ok(fs::rename(file, dir.join(CURRENT_FILE))?)
}

/// The state as one applied entry left it, which the snapshot writer
/// serializes while later entries apply.
pub(crate) struct Image {
    pub(crate) meta: SnapshotMeta,
    contents: Contents,
}

enum Contents {
    Memory { state: Box<KvState>, pin: SharedPin, through: Version },
    Timestamped { state: Box<KvState>, head: StoreHead, versions: Vec<Exported> },
    Runs([u8; 32]),
}

impl Image {
    pub(crate) fn reference(meta: SnapshotMeta, digest: [u8; 32]) -> Self {
        Self { meta, contents: Contents::Runs(digest) }
    }

    pub(crate) fn new(meta: SnapshotMeta, state: &KvState) -> Result<Self, VersionError> {
        let contents = match state.snapshot_runs {
            Some(digest) => Contents::Runs(digest),
            None if state.closed != 0 => {
                // A later decide may insert below the export revision. Copy
                // the applied prefix while the applier still holds it.
                let head = StoreHead {
                    watermark: state.store.watermark(),
                    applied: state.store.applied(),
                };
                let pin = state.store.pin(head.watermark)?;
                let versions = pin.export(head.applied).collect();
                Contents::Timestamped { state: Box::new(state.clone()), head, versions }
            }
            None => Contents::Memory {
                state: Box::new(state.clone()),
                pin: state.store.pin_shared(state.store.watermark())?,
                through: state.store.applied(),
            },
        };
        Ok(Self { meta, contents })
    }
}

/// Create the snapshot directory, durably, and return its absolute path.
pub(crate) fn create_dir(dir: &Path) -> Result<PathBuf, SnapshotError> {
    let dir = std::path::absolute(dir)?;
    fs::create_dir_all(&dir)?;
    // The new directory entry must survive a crash as well as the file in it.
    if let Some(parent) = dir.parent() {
        sync_dir(parent)?;
    }
    Ok(dir)
}

pub(crate) fn current_path(dir: &Path) -> PathBuf {
    dir.join(CURRENT_FILE)
}

/// The file one receive streams into. Each receive has its own, so concurrent receives never
/// share a file, and dropping the handle deletes what a cancelled or refused receive left.
pub(crate) struct Incoming(PathBuf);

impl Incoming {
    pub(crate) fn new(dir: &Path, rx: u64) -> Self {
        Self(dir.join(format!("{INCOMING_FILE}-{rx}")))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(&self.0)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "removing a received snapshot file");
        }
    }
}

/// Delete what receives a crash interrupted. Boot runs this before any receive starts.
pub(crate) fn remove_incoming(dir: &Path) -> Result<(), SnapshotError> {
    if !fs::exists(dir)? {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let stale = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(INCOMING_FILE));
        if stale {
            fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Read `dir/current`, or `None` if no snapshot was ever written.
pub(crate) fn read(dir: &Path) -> Result<Option<(SnapshotMeta, KvState)>, SnapshotError> {
    let path = current_path(dir);
    if !fs::exists(&path)? {
        return Ok(None);
    }
    read_file(&path).map(Some)
}

pub(crate) fn read_file(path: &Path) -> Result<(SnapshotMeta, KvState), SnapshotError> {
    let bytes = fs::read(path)?;
    let decode = |source| SnapshotError::Decode { path: path.to_path_buf(), source };
    let (meta, rest) = split_meta(&bytes, path)?;
    let meta = postcard::from_bytes(meta).map_err(decode)?;
    let (head, rest) = postcard::take_from_bytes::<StoreHead>(rest).map_err(decode)?;
    let (mut state, rest) = postcard::take_from_bytes::<KvState>(rest).map_err(decode)?;
    let mut rest = read_closed(&mut state, rest).map_err(decode)?;
    if state.closed != 0 && head.applied > state.closed {
        return Err(decode(postcard::Error::DeserializeBadEncoding));
    }
    if let Some((&RUNS_TAG, digest)) = rest.split_first() {
        if head.watermark != 0 || head.applied != 0 {
            return Err(SnapshotError::RunReference { path: path.to_path_buf() });
        }
        state.snapshot_runs = Some(
            digest
                .try_into()
                .map_err(|_| SnapshotError::RunReference { path: path.to_path_buf() })?,
        );
        return Ok((meta, state));
    }
    let mut versions = Vec::new();
    loop {
        match rest.split_first() {
            Some((&END_TAG, _)) => break,
            Some((&FENCE_TAG, tail)) => {
                let (fence, tail) = postcard::take_from_bytes(tail).map_err(decode)?;
                state.write_fence = Some(fence);
                rest = tail;
            }
            Some((&TOPOLOGY_TAG, tail)) => {
                let (topology, tail) = postcard::take_from_bytes(tail).map_err(decode)?;
                state.topology = topology;
                rest = tail;
            }
            Some((&VERSION_TAG, tail)) => {
                let (version, tail) =
                    postcard::take_from_bytes::<Exported>(tail).map_err(decode)?;
                versions.push(version);
                rest = tail;
            }
            _ => return Err(SnapshotError::Truncated { path: path.to_path_buf() }),
        }
    }
    state.store = Arc::new(Store::import(head.watermark, head.applied, versions)?);
    Ok((meta, state))
}

/// Read only what a snapshot covers, leaving its state undecoded.
pub(crate) fn read_meta(path: &Path) -> Result<SnapshotMeta, SnapshotError> {
    let mut file = File::open(path)?;
    let mut len = [0; META_LEN_BYTES];
    file.read_exact(&mut len)?;
    let mut meta = vec![0; u32::from_le_bytes(len) as usize];
    file.read_exact(&mut meta)?;
    postcard::from_bytes(&meta)
        .map_err(|source| SnapshotError::Decode { path: path.to_path_buf(), source })
}

fn split_meta<'a>(bytes: &'a [u8], path: &Path) -> Result<(&'a [u8], &'a [u8]), SnapshotError> {
    let truncated = || SnapshotError::Truncated { path: path.to_path_buf() };
    let (len, rest) = bytes.split_first_chunk::<META_LEN_BYTES>().ok_or_else(truncated)?;
    let len = u32::from_le_bytes(*len) as usize;
    if rest.len() < len {
        return Err(truncated());
    }
    Ok(rest.split_at(len))
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use dedalus_raft::RaftNode;

    use super::*;
    use crate::incarnation::{MemberId, Slot};

    #[test]
    fn transfer_snapshot_position_and_run_digest() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let voter = MemberId::first(Slot(0)).node();
        let node = RaftNode::new(crate::raft_config(Slot(0)), &[voter]);
        let meta = node.snapshot_meta().clone();
        let mut marker = KvState::default();
        marker.snapshot_runs = Some([42; 32]);
        let image = Image::new(meta.clone(), &marker)?;
        let path = write_temp(dir.path(), &image)?;
        assert_eq!(read_meta(&path)?, meta);
        let (_, decoded) = read_file(&path)?;
        assert_eq!(decoded.snapshot_runs, marker.snapshot_runs);
        assert_eq!(decoded.store.bytes(), 0);
        Ok(())
    }
}
