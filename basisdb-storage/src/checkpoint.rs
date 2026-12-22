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
use object_store::{
    CopyMode, CopyOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, WriteMultipart,
};
use sha2::{Digest, Sha256};

use crate::engine::{Engine, RUNS, Shared, join_path};
use crate::error::{Corruption, Error};
use crate::manifest::{CheckpointFile, FileRef, Manifest};
use crate::read::View;
use crate::run::Run;

const SNAPSHOTS: &str = "snapshots";
const PAYLOADS: &str = "payloads";
const PAYLOAD_CHUNK: usize = 64 * 1024;

/// A durable manifest and the run handles it needs while publishing.
#[derive(Debug)]
pub struct RunCheckpoint {
    shared: Arc<Shared>,
    runs: Vec<Arc<Run>>,
    manifest: Manifest,
}

impl Engine {
    /// Pin the durable state while newer revisions continue applying.
    pub fn capture_checkpoint(&self) -> Result<RunCheckpoint, Error> {
        self.check_writer()?;
        Ok(RunCheckpoint {
            shared: self.shared.clone(),
            runs: self.shared.view().runs.clone(),
            manifest: self.manifest.clone(),
        })
    }

    /// Install a snapshot in this replica's private root. Raft must first
    /// approve the snapshot's log position.
    pub async fn restore_checkpoint(
        &mut self,
        shared_root: &Path,
        digest: [u8; 32],
    ) -> Result<(), Error> {
        self.check_writer()?;
        let path = join_path(shared_root, &RunCheckpoint::manifest_path(&digest));
        let store = &*self.shared.checkpoints;
        let got = store.get(&path).await.map_err(|error| Error::store(&path, error))?;
        let bytes = got.bytes().await.map_err(|error| Error::store(&path, error))?;
        let mut next = RunCheckpoint::decode(&bytes, &digest)
            .map_err(|reason| Error::corrupt(&path, reason))?;
        if let Some(file) = next.checkpoint_file.take() {
            let mut digest = file.sha256;
            let mut remaining = file.bytes;
            let mut payload = Vec::new();
            while remaining > 0 {
                let path = join_path(shared_root, &RunCheckpoint::payload_path(&digest));
                let got = store.get(&path).await.map_err(|error| Error::store(&path, error))?;
                let bytes = got.bytes().await.map_err(|error| Error::store(&path, error))?;
                digest = RunCheckpoint::next_payload(&bytes, &digest, &mut remaining)
                    .map_err(|reason| Error::corrupt(&path, reason))?;
                payload.extend_from_slice(&bytes[32..]);
            }
            next.checkpoint = payload.into();
        }
        if next.applied < self.reader().applied() || next.watermark < self.reader().watermark() {
            return Err(Error::StaleCheckpoint);
        }
        next.sequence = self.manifest.sequence + 1;
        let mut runs = Vec::with_capacity(next.runs.len());
        for (position, file) in next.runs.iter_mut().enumerate() {
            let source = join_path(shared_root, &RunCheckpoint::run_path(&file.sha256));
            file.location =
                format!("{RUNS}/snapshot-{:020}-{position}-{}", next.sequence, hex(&file.sha256));
            let target = join_path(&self.shared.root, &file.location);
            if Arc::ptr_eq(&self.shared.store, &self.shared.checkpoints) {
                copy_once(store, &source, &target).await?;
            } else {
                transfer(store, &source, &*self.shared.store, &target, file).await?;
            }
            runs.push(Arc::new(Run::lazy(
                self.shared.claim_id(),
                file.clone(),
                &self.shared.root,
                self.shared.store.clone(),
                self.shared.cache.clone(),
            )));
        }
        let prior = self.shared.view();
        self.commit(next).await?;
        self.frozen = None;
        self.retired.extend(prior.runs.iter().cloned());
        self.shared.watermark.store(self.manifest.watermark, Ordering::Release);
        self.shared.publish_view(View { memtables: vec![Arc::default()], runs });
        self.shared.applied.store(self.manifest.applied, Ordering::Release);
        self.prune_manifests().await
    }
}

impl RunCheckpoint {
    /// Resolve shared objects from their digests, never from a remote path.
    pub fn manifest_path(digest: &[u8; 32]) -> String {
        format!("{SNAPSHOTS}/{}", hex(digest))
    }

    pub fn run_path(digest: &[u8; 32]) -> String {
        format!("{RUNS}/{}", hex(digest))
    }

    pub fn payload_path(digest: &[u8; 32]) -> String {
        format!("{PAYLOADS}/{}", hex(digest))
    }

    pub fn next_payload(
        bytes: &[u8],
        digest: &[u8; 32],
        remaining: &mut u64,
    ) -> Result<[u8; 32], Corruption> {
        let length = (*remaining).min(PAYLOAD_CHUNK as u64);
        if bytes.len() as u64 != length + 32 || Sha256::digest(bytes).as_slice() != digest {
            return Err(Corruption::FileDigest);
        }
        let mut next = [0; 32];
        next.copy_from_slice(&bytes[..32]);
        *remaining -= length;
        if (*remaining == 0) != (next == [0; 32]) {
            return Err(Corruption::FileDigest);
        }
        Ok(next)
    }

    /// Verify the snapshot reference before decoding its manifest.
    pub fn decode(bytes: &[u8], digest: &[u8; 32]) -> Result<Manifest, Corruption> {
        if Sha256::digest(bytes).as_slice() != digest {
            return Err(Corruption::FileDigest);
        }
        Manifest::decode(bytes)
    }

    /// Collect shared objects unreachable from protected snapshots. The caller
    /// must exclude concurrent publication, restore, and changes to protection.
    pub async fn collect_shared(
        &self,
        shared_root: &Path,
        protected: &[[u8; 32]],
    ) -> Result<(), Error> {
        let store = &*self.shared.checkpoints;
        let mut live = HashSet::new();
        for digest in protected {
            let path = join_path(shared_root, &Self::manifest_path(digest));
            let got = store.get(&path).await.map_err(|error| Error::store(&path, error))?;
            let bytes = got.bytes().await.map_err(|error| Error::store(&path, error))?;
            let manifest =
                Self::decode(&bytes, digest).map_err(|reason| Error::corrupt(&path, reason))?;
            live.insert(path);
            if let Some(file) = &manifest.checkpoint_file {
                let mut digest = file.sha256;
                let mut remaining = file.bytes;
                while remaining > 0 {
                    let path = join_path(shared_root, &Self::payload_path(&digest));
                    let got = store.get(&path).await.map_err(|error| Error::store(&path, error))?;
                    let bytes = got.bytes().await.map_err(|error| Error::store(&path, error))?;
                    digest = Self::next_payload(&bytes, &digest, &mut remaining)
                        .map_err(|reason| Error::corrupt(&path, reason))?;
                    live.insert(path);
                }
            }
            live.extend(
                manifest
                    .runs
                    .iter()
                    .map(|file| join_path(shared_root, &RunCheckpoint::run_path(&file.sha256))),
            );
        }
        for directory in [SNAPSHOTS, RUNS, PAYLOADS] {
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
        let store = &*self.shared.checkpoints;
        let mut manifest = self.manifest.clone();
        for (file, run) in manifest.runs.iter_mut().zip(&self.runs) {
            file.location = RunCheckpoint::run_path(&file.sha256);
            let target = join_path(shared_root, &file.location);
            if Arc::ptr_eq(&self.shared.store, &self.shared.checkpoints) {
                copy_once(store, run.location(), &target).await?;
                continue;
            }
            // The name commits to the contents. Repeated checkpoints need
            // only transfer newly created runs.
            match store.head(&target).await {
                Ok(meta) if meta.size == file.bytes => continue,
                Ok(_) => return Err(Error::corrupt(&target, Corruption::FileDigest)),
                Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(Error::store(&target, error)),
            }
            transfer(&*self.shared.store, run.location(), store, &target, file).await?;
        }
        let bytes = manifest.encode();
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        let path = join_path(shared_root, &RunCheckpoint::manifest_path(&digest));
        let options = PutOptions { mode: PutMode::Create, ..PutOptions::default() };
        match store.put_opts(&path, bytes.into(), options).await {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(digest),
            Err(error) => Err(Error::store(&path, error)),
        }
    }

    pub async fn publish_manifest(
        store: &dyn ObjectStore,
        shared_root: &Path,
        mut manifest: Manifest,
    ) -> Result<[u8; 32], Error> {
        if !manifest.checkpoint.is_empty() {
            let mut sha256 = [0; 32];
            for part in manifest.checkpoint.chunks(PAYLOAD_CHUNK).rev() {
                let mut bytes = sha256.to_vec();
                bytes.extend_from_slice(part);
                sha256 = Sha256::digest(&bytes).into();
                let path = join_path(shared_root, &Self::payload_path(&sha256));
                let options = PutOptions { mode: PutMode::Create, ..PutOptions::default() };
                match store.put_opts(&path, bytes.into(), options).await {
                    Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
                    Err(error) => return Err(Error::store(&path, error)),
                }
            }
            manifest.checkpoint_file =
                Some(CheckpointFile { bytes: manifest.checkpoint.len() as u64, sha256 });
            manifest.checkpoint = Arc::default();
        }
        let bytes = manifest.encode();
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        let path = join_path(shared_root, &RunCheckpoint::manifest_path(&digest));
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

/// A cross-store copy cannot use a filesystem hard link. Publish only
/// complete, verified objects, with one part in flight at a time.
async fn transfer(
    from: &dyn ObjectStore,
    source: &Path,
    to: &dyn ObjectStore,
    target: &Path,
    file: &FileRef,
) -> Result<(), Error> {
    let read = |e| Error::store(source, e);
    let write = |e| Error::store(target, e);
    let input = from.get(source).await.map_err(read)?;
    if input.meta.size != file.bytes {
        return Err(Error::corrupt(source, Corruption::FileDigest));
    }
    let mut stream = input.into_stream();
    let mut upload = WriteMultipart::new(to.put_multipart(target).await.map_err(write)?);
    let copy = async {
        let mut hash = Sha256::new();
        while let Some(chunk) = stream.try_next().await.map_err(read)? {
            hash.update(&chunk);
            upload.wait_for_capacity(1).await.map_err(write)?;
            upload.put(chunk);
        }
        if hash.finalize().as_slice() != file.sha256 {
            return Err(Error::corrupt(source, Corruption::FileDigest));
        }
        Ok(())
    }
    .await;
    if let Err(error) = copy {
        upload.abort().await.map_err(write)?;
        return Err(error);
    }
    upload.finish().await.map_err(write)?;
    Ok(())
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
