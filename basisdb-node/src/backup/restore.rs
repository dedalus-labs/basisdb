//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use dedalus_raft::raft::Persistent;
use dedalus_raft::{Configuration, RaftNode, SnapshotMeta};
use object_store::{ObjectStoreExt, WriteMultipart};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use super::repository::{Archive, Backup, Repository};
use super::{Cut, Files, MANIFEST, MAX_MEMORY_IMAGE_BYTES, MAX_RANGES, Manifest, report};
use crate::command::KvState;
use crate::range::{RangeId, spans};
use crate::runtime::runs::{RunStore, run_objects};
use crate::snapshot::{self, Image};
use crate::store::{RaftStore, sync_dir};
use crate::{MemberId, NodeConfig};

const RESTORE_MARKER: &str = ".basisdb-restore";

/// Prepare an offline, single-voter seed from a committed backup.
pub async fn restore_cluster(config: &NodeConfig, id: &str) -> Result<String> {
    let url = config.backup_store.as_deref().context("storage.backup_store is not configured")?;
    let repository = Repository::s3(url, config.encryption.clone())?;
    restore_from(config, &repository, id).await
}

pub(crate) async fn restore_from(
    config: &NodeConfig,
    repository: &Repository,
    id: &str,
) -> Result<String> {
    config.validate()?;
    ensure!(
        !config.join && config.peers.len() == 1,
        "restore needs a single-voter seed configuration"
    );
    let backup = repository.backup(id)?;
    let manifest =
        backup.metadata::<Manifest>(MANIFEST).await?.context("backup has no committed manifest")?;
    let layout = spans(&config.split_keys)?;
    ensure!(
        layout.len() <= MAX_RANGES && layout.len() == manifest.ranges.len(),
        "backup and target have different range layouts"
    );
    for ((id, span), cut) in layout.iter().zip(&manifest.ranges) {
        ensure!(cut.for_range(*id, span), "backup and target have different range layouts");
        ensure!(
            cut.watermark <= cut.revision
                && cut.revision <= cut.index
                && cut.index < u64::MAX
                && cut.term < u64::MAX,
            "invalid backup revision or Raft position"
        );
        ensure!(
            config.run_store_dir.is_some() == matches!(cut.files, Files::Runs { .. }),
            "backup and target use different storage backends"
        );
    }

    let requested_target = std::path::absolute(config.storage.data_dir.as_str())?;
    let target = destination(&requested_target)?;
    ensure!(
        target.symlink_metadata().is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
        "restore target data directory must not exist"
    );
    let stage = staging(&target)?;
    let mut staged = config.clone();
    staged.storage.data_dir = stage.path().to_string_lossy().as_ref().into();
    basisdb_crypto::prepare_directory(stage.path(), config.encryption.as_ref())?;

    let external = if let Some(run_store) = &config.run_store_dir {
        let run_store = std::path::absolute(run_store)?;
        if let Ok(relative) =
            run_store.strip_prefix(&requested_target).or_else(|_| run_store.strip_prefix(&target))
        {
            ensure!(
                !relative.as_os_str().is_empty(),
                "run store must be separate from the node directory"
            );
            ensure!(
                relative.components().all(|part| matches!(part, std::path::Component::Normal(_))),
                "run store path must be normalized"
            );
            staged.run_store_dir = Some(stage.path().join(relative));
            None
        } else {
            let run_store = destination(&run_store)?;
            ensure!(
                !target.starts_with(&run_store),
                "the run store cannot contain the node directory"
            );
            let mut hash = Sha256::new();
            hash.update(target.as_os_str().as_encoded_bytes());
            hash.update(serde_json::to_vec(&manifest)?);
            let marker = hash.finalize().to_vec();
            let tmp = staging(&run_store)?;
            staged.run_store_dir = Some(tmp.path().to_path_buf());
            Some((run_store, tmp, marker))
        }
    } else {
        None
    };
    if let Some(dir) = &staged.run_store_dir {
        basisdb_crypto::prepare_directory(dir, config.encryption.as_ref())?;
    }

    let member = MemberId::first(config.slot);
    let mut states = Vec::with_capacity(layout.len());
    for cut in &manifest.ranges {
        states.push(
            restore_range(&backup, &staged, cut, member)
                .await
                .with_context(|| format!("restoring range {}", cut.range))?,
        );
    }
    if let Some((run_store, tmp, marker)) = external {
        let mut file = basisdb_crypto::Writer::create(
            &tmp.path().join(RESTORE_MARKER),
            config.encryption.as_ref(),
        )?;
        file.write_all(&marker)?;
        file.finish()?.sync_all()?;
        sync_dir(tmp.path())?;
        if publish_run_store(tmp.path(), &run_store, &marker, config.encryption.as_ref())? {
            staged.run_store_dir = Some(run_store);
            verify_published_runs(&staged, &manifest.ranges, member).await?;
        }
    }
    config.durability.with_key(config.encryption.as_ref()).vouch_for_seed(member, &states).await?;
    sync_dir(stage.path())?;
    publish(stage.path(), &target)?;
    let summaries: Vec<_> = manifest.ranges.iter().map(Cut::summary).collect();
    report(id, &summaries)
}

async fn restore_range(
    backup: &Backup<'_>,
    seed: &NodeConfig,
    cut: &Cut,
    member: MemberId,
) -> Result<Persistent> {
    let id = RangeId(cut.range);
    let config = seed.for_range(id);
    let dir = config.snapshot_dir();
    snapshot::create_dir(&dir)?;
    let meta = SnapshotMeta {
        index: cut.index,
        term: cut.term,
        configuration: Configuration::simple([member.node()]),
    };

    let image = match &cut.files {
        Files::Memory(archive) => {
            ensure!(
                archive.bytes <= MAX_MEMORY_IMAGE_BYTES,
                "memory snapshot exceeds the backup size limit"
            );
            let source = dir.join("restore-source");
            let mut file = fs_err::tokio::File::create(&source).await?;
            backup
                .unpack(archive, async |chunk| {
                    file.write_all(&chunk).await?;
                    Ok(())
                })
                .await?;
            file.sync_all().await?;
            drop(file);
            let key = config.encryption.clone();
            let (captured, state) = tokio::task::spawn_blocking(move || {
                let read = snapshot::read_file(&source, key.as_ref());
                fs_err::remove_file(source)?;
                read
            })
            .await??;
            ensure!(state.snapshot_runs.is_none(), "expected a memory snapshot");
            verify_state(cut, &captured, &state).await?;
            let mut state = state;
            state.reset_cluster_identity();
            Image::new(meta.clone(), &state)?
        }
        Files::Runs { manifest, runs } => {
            let digest = restore_runs(backup, seed, cut, member, &meta, manifest, runs).await?;
            Image::reference(meta.clone(), digest)
        }
    };
    let key = config.encryption.clone();
    let saved = tokio::task::spawn_blocking(move || {
        let temp = snapshot::write_temp(&dir, &image, key.as_ref())?;
        snapshot::place(&dir, &temp)?;
        sync_dir(&dir)?;
        snapshot::read(&dir, key.as_ref())
    })
    .await??;
    ensure!(
        saved.is_some_and(|(saved, _)| saved == meta),
        "seed snapshot did not reopen at the expected position"
    );

    let initial = RaftNode::new(config.consensus.clone(), &[member.node()]).persistent().clone();
    let mut persistent = initial.clone();
    persistent.term = meta.term;
    crate::runtime::restore_snapshot(&mut persistent, meta)?;
    let mut wal =
        RaftStore::open_encrypted(&config.raft_dir(), initial.clone(), config.encryption.as_ref())?;
    wal.save(&persistent)?;
    drop(wal);
    let reopened =
        RaftStore::open_encrypted(&config.raft_dir(), initial, config.encryption.as_ref())?;
    ensure!(
        reopened.persistent().term == persistent.term
            && reopened.persistent().log.snapshot_index() == persistent.log.snapshot_index()
            && reopened.persistent().log.snapshot_term() == persistent.log.snapshot_term()
            && crate::incarnation::configuration(reopened.persistent())
                == crate::incarnation::configuration(&persistent),
        "seed WAL did not reopen at the expected position"
    );
    sync_dir(&config.raft_dir())?;
    sync_dir(Path::new(config.storage.data_dir.as_str()))?;
    sync_dir(Path::new(seed.storage.data_dir.as_str()).join("ranges").as_path())?;
    Ok(reopened.persistent().clone())
}

async fn restore_runs(
    backup: &Backup<'_>,
    seed: &NodeConfig,
    cut: &Cut,
    member: MemberId,
    target: &SnapshotMeta,
    archived: &Archive,
    runs: &[Archive],
) -> Result<[u8; 32]> {
    let mut bytes = Vec::new();
    ensure!(archived.bytes <= 1 << 30, "run checkpoint metadata is too large");
    backup
        .unpack(archived, async |chunk| {
            bytes.extend_from_slice(&chunk);
            Ok(())
        })
        .await?;
    let mut manifest = basisdb_storage::Manifest::decode(&bytes)?;
    ensure!(
        manifest.applied == cut.revision
            && manifest.watermark == cut.watermark
            && manifest.runs.len() == runs.len(),
        "run manifest does not match the backup cut"
    );
    let (captured, mut state): (SnapshotMeta, KvState) =
        postcard::from_bytes(&manifest.checkpoint)?;
    ensure!(
        captured.index == cut.index && captured.term == cut.term,
        "run metadata disagrees with backup"
    );
    state.reset_cluster_identity();
    manifest.checkpoint = postcard::to_stdvec(&(target, &state))?.into();

    let store_dir = seed.run_store_dir.as_ref().context("target run store is missing")?;
    let store = run_objects(store_dir, seed.encryption.as_ref())?;
    let mut target = RunStore::open(seed, RangeId(cut.range), member)
        .await?
        .context("target run store is missing")?;
    for (archive, reference) in runs.iter().zip(&manifest.runs) {
        ensure!(
            archive.sha256 == reference.sha256 && archive.bytes == reference.bytes,
            "archived run does not match its manifest reference"
        );
        let path = basisdb_storage::shared_run_path(&target.shared, &reference.sha256);
        if store.head(&path).await.is_ok() {
            // Equal plaintext hashes name the same run. Still verify every archive reference.
            backup.unpack(archive, async |_| Ok(())).await?;
            continue;
        }
        let mut upload = WriteMultipart::new(store.put_multipart(&path).await?);
        let copied = backup
            .unpack(archive, async |chunk| {
                upload.wait_for_capacity(1).await?;
                upload.put(chunk.into());
                Ok(())
            })
            .await;
        if let Err(error) = copied {
            if let Err(abort) = upload.abort().await {
                tracing::warn!(%abort, "aborting staged run upload");
            }
            return Err(error);
        }
        upload.finish().await?;
    }
    target.engine.install_checkpoint(&target.shared, manifest).await?;
    state.runs = Some(target.engine.reader().clone());
    verify_state(cut, &captured, &state).await?;
    let digest = target.engine.capture_checkpoint()?.publish(&target.shared).await?;
    sync_children(store_dir)?;
    Ok(digest)
}

async fn verify_state(cut: &Cut, meta: &SnapshotMeta, state: &KvState) -> Result<()> {
    let store = state.read_store();
    ensure!(
        meta.index == cut.index
            && meta.term == cut.term
            && store.applied() == cut.revision
            && store.watermark() == cut.watermark
            && cut.revision <= state.applied
            && state.applied <= cut.index,
        "snapshot position does not match backup cut"
    );
    let digest = store.pin(cut.revision)?.digest().await?;
    ensure!(digest == cut.digest, "restored digest differs from backup cut");
    Ok(())
}

async fn verify_published_runs(config: &NodeConfig, cuts: &[Cut], member: MemberId) -> Result<()> {
    use futures_util::TryStreamExt;

    for cut in cuts {
        let run_store = RunStore::open(config, RangeId(cut.range), member)
            .await?
            .context("published run store is missing")?;
        let (meta, state) =
            run_store.checkpoint()?.context("published run checkpoint is missing")?;
        verify_state(cut, &meta, &state).await?;
        let checkpoint = run_store.engine.capture_checkpoint()?;
        for (position, run) in checkpoint.manifest().runs.iter().enumerate() {
            let mut hash = Sha256::new();
            let object = checkpoint.get_run(position).await?;
            ensure!(object.meta.size == run.bytes, "published run length mismatch");
            let mut stream = object.into_stream();
            while let Some(chunk) = stream.try_next().await? {
                hash.update(chunk);
            }
            ensure!(hash.finalize().as_slice() == run.sha256, "published run checksum mismatch");
        }
    }
    Ok(())
}

fn destination(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let name = path.file_name().context("restore destination must name a directory")?;
    let parent = path.parent().context("restore destination must have a parent")?;
    Ok(fs_err::canonicalize(parent)?.join(name))
}

fn staging(target: &Path) -> Result<tempfile::TempDir> {
    let parent = target.parent().context("restore destination must have a parent")?;
    Ok(tempfile::Builder::new().prefix(".basisdb-restore-").tempdir_in(parent)?)
}

fn publish_run_store(
    source: &Path,
    target: &Path,
    marker: &[u8],
    key: Option<&basisdb_crypto::ClusterKey>,
) -> Result<bool> {
    if let Err(error) = publish(source, target) {
        let same = (|| -> std::io::Result<bool> {
            let mut found = [0; 32];
            let mut reader = basisdb_crypto::Reader::open(&target.join(RESTORE_MARKER), key)?;
            if reader.len() != found.len() as u64 {
                return Ok(false);
            }
            reader.read_exact(&mut found)?;
            Ok(found == marker)
        })()
        .unwrap_or(false);
        if !same {
            return Err(error).context("publishing fresh run store");
        }
        // A previous attempt published this exact run store before the seed.
        sync_dir(target.parent().context("run store must have a parent")?)?;
        return Ok(true);
    }
    Ok(false)
}

fn publish(source: &Path, target: &Path) -> Result<()> {
    renameat_with(CWD, source, CWD, target, RenameFlags::NOREPLACE)
        .with_context(|| format!("publishing restored directory {}", target.display()))?;
    sync_dir(target.parent().context("restore destination must have a parent")?)?;
    Ok(())
}

fn sync_children(path: &Path) -> Result<()> {
    for entry in fs_err::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_children(&entry.path())?;
        }
    }
    sync_dir(path)?;
    Ok(())
}
