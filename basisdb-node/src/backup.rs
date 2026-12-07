//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Back up committed range cuts and restore them as a new cluster.

mod repository;
mod restore;

use std::io;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::http::header::AUTHORIZATION;
use basisdb_proto::generated::basisdb::admin::v1::{
    AdminServiceClient, BackupRange, BackupRequest, BackupResponse,
};
use basisdb_storage::{EnginePin, RunCheckpoint};
use connectrpc::client::{ClientConfig, HttpClient};
use connectrpc::{ConnectError, ErrorCode};
use dedalus_raft::SnapshotMeta;
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use tokio_util::io::StreamReader;

pub(crate) use repository::Repository;
#[cfg(test)]
pub(crate) use repository::UploadGate;
pub use restore::restore_cluster;
#[cfg(test)]
pub(crate) use restore::restore_from;

use self::repository::{Archive, Backup};
use crate::command::KvState;
use crate::range::{RangeId, Span, spans};
use crate::read_store::ReadPin;
use crate::service::KvApi;
use crate::snapshot::{self, Image};
use crate::{AdminToken, ClientAuth, ClusterKey, NodeConfig};

const MANIFEST: &str = "manifest";
const MAX_RANGES: usize = 1024;
const MAX_MEMORY_IMAGE_BYTES: u64 = 4 << 30;

pub(crate) enum Capture {
    Memory(Box<Image>),
    Runs(Box<RunCheckpoint>, EnginePin),
}

#[derive(Deserialize, Serialize)]
struct Manifest {
    ranges: Vec<Cut>,
}

#[derive(Deserialize, Serialize)]
struct Cut {
    range: u64,
    start: Vec<u8>,
    end: Option<Vec<u8>>,
    revision: u64,
    watermark: u64,
    index: u64,
    term: u64,
    digest: String,
    files: Files,
}

#[derive(Deserialize, Serialize)]
enum Files {
    Memory(Archive),
    Runs { manifest: Archive, runs: Vec<Archive> },
}

impl Cut {
    fn for_range(&self, id: RangeId, span: &Span) -> bool {
        self.range == id.0 && self.start == span.start && self.end == span.end
    }

    fn summary(&self) -> BackupRange {
        BackupRange {
            range_id: self.range,
            revision: self.revision,
            snapshot_index: self.index,
            snapshot_term: self.term,
            watermark: self.watermark,
            digest: self.digest.clone(),
            ..Default::default()
        }
    }
}

fn receipt(range: RangeId) -> String {
    format!("range-{}", range.0)
}

pub(crate) async fn handle(
    api: &KvApi,
    id: &str,
    range: u64,
) -> Result<BackupResponse, ConnectError> {
    let repository = api.backup.as_ref().ok_or_else(|| {
        ConnectError::failed_precondition("storage.backup_store is not configured")
    })?;
    let backup =
        repository.backup(id).map_err(|error| ConnectError::invalid_argument(error.to_string()))?;
    let _permit = repository
        .jobs
        .try_acquire()
        .map_err(|_| ConnectError::resource_exhausted("too many backups in progress"))?;
    let hosted = api.ranges.iter().count();
    if hosted > MAX_RANGES {
        return Err(ConnectError::resource_exhausted("too many ranges for one backup"));
    }

    if let Some(manifest) = backup.metadata::<Manifest>(MANIFEST).await.map_err(backup_error)? {
        if manifest.ranges.len() != hosted
            || !manifest
                .ranges
                .iter()
                .zip(api.ranges.iter())
                .all(|(cut, range)| cut.for_range(range.id, &range.span))
        {
            return Err(ConnectError::failed_precondition(
                "backup cut uses a different range layout",
            ));
        }
        if range != 0 {
            api.ranges.select(range)?;
        }
        let ranges = manifest
            .ranges
            .iter()
            .filter(|cut| range == 0 || range == cut.range)
            .map(Cut::summary)
            .collect();
        return Ok(BackupResponse { ranges, ..Default::default() });
    }

    if range == 0 {
        let mut ranges = Vec::with_capacity(hosted);
        for hosted in api.ranges.iter() {
            let cut = backup
                .metadata::<Cut>(&receipt(hosted.id))
                .await
                .map_err(backup_error)?
                .ok_or_else(|| {
                    ConnectError::failed_precondition(format!(
                        "range {} has no backup cut",
                        hosted.id
                    ))
                })?;
            if !cut.for_range(hosted.id, &hosted.span) {
                return Err(ConnectError::failed_precondition(
                    "backup cut uses a different range layout",
                ));
            }
            ranges.push(cut);
        }
        let manifest =
            backup.put_metadata(MANIFEST, Manifest { ranges }).await.map_err(backup_error)?;
        let ranges = manifest.ranges.iter().map(Cut::summary).collect();
        return Ok(BackupResponse { ranges, ..Default::default() });
    }

    let hosted = api.ranges.select(range)?;
    let name = receipt(hosted.id);
    let cut = if let Some(cut) = backup.metadata::<Cut>(&name).await.map_err(backup_error)? {
        cut
    } else {
        let capture = hosted.runtime.backup_cut().await?;
        let cut = archive_cut(
            &backup,
            hosted.id,
            &hosted.span,
            capture,
            hosted.runtime.config().encryption.clone(),
        )
        .await
        .map_err(backup_error)?;
        backup.put_metadata(&name, cut).await.map_err(backup_error)?
    };
    if !cut.for_range(hosted.id, &hosted.span) {
        return Err(ConnectError::failed_precondition("backup cut uses a different range layout"));
    }
    Ok(BackupResponse { ranges: vec![cut.summary()], ..Default::default() })
}

async fn archive_cut(
    backup: &Backup<'_>,
    range: RangeId,
    span: &Span,
    capture: Capture,
    key: Option<ClusterKey>,
) -> Result<Cut> {
    let (meta, revision, watermark, digest, files) = match capture {
        Capture::Memory(mut image) => {
            let (dir, path, meta, revision, watermark, digest) =
                tokio::task::spawn_blocking(move || -> Result<_> {
                    let (revision, watermark, digest) = image.backup_digest()?;
                    image.reset_cluster_identity();
                    let dir = tempfile::tempdir()?;
                    let path = snapshot::write_temp(dir.path(), &image, key.as_ref())?;
                    Ok((dir, path, image.meta, revision, watermark, digest))
                })
                .await??;
            ensure!(
                fs_err::metadata(&path)?.len() <= MAX_MEMORY_IMAGE_BYTES,
                "memory snapshot exceeds the backup size limit"
            );
            let file = fs_err::tokio::File::open(path).await?;
            let archive = backup.archive(file).await?;
            drop(dir);
            (meta, revision, watermark, digest, Files::Memory(archive))
        }
        Capture::Runs(checkpoint, pin) => {
            let source = checkpoint.manifest();
            let (meta, mut state): (SnapshotMeta, KvState) =
                postcard::from_bytes(&source.checkpoint)?;
            let revision = pin.version();
            ensure!(revision == source.applied, "run checkpoint and backup pin disagree");
            let digest = ReadPin::Runs(pin).digest().await?;
            let mut runs = Vec::with_capacity(source.runs.len());
            for (position, reference) in source.runs.iter().enumerate() {
                let object = checkpoint.get_run(position).await?;
                let stream = object.into_stream().map_err(io::Error::other);
                let archive = backup.archive(StreamReader::new(stream)).await?;
                ensure!(
                    archive.sha256 == reference.sha256 && archive.bytes == reference.bytes,
                    "source run checksum or length mismatch"
                );
                runs.push(archive);
            }
            let mut manifest = source.clone();
            state.reset_cluster_identity();
            manifest.checkpoint = postcard::to_stdvec(&(&meta, state))?.into();
            let manifest = backup.archive(manifest.encode().as_slice()).await?;
            (meta, revision, source.watermark, digest, Files::Runs { manifest, runs })
        }
    };
    ensure!(watermark <= revision && revision <= meta.index, "invalid backup revision");
    Ok(Cut {
        range: range.0,
        start: span.start.clone(),
        end: span.end.clone(),
        revision,
        watermark,
        index: meta.index,
        term: meta.term,
        digest,
        files,
    })
}

fn backup_error(error: anyhow::Error) -> ConnectError {
    let error = error.context("backup failed");
    tracing::warn!(error = %error, "backup repository operation failed");
    ConnectError::unavailable(format!("{error:#}"))
}

/// Capture all ranges through their configured API addresses and publish the backup.
pub async fn backup_cluster(
    config: &NodeConfig,
    token: Option<&AdminToken>,
    id: &str,
) -> Result<String> {
    ensure!(
        token.is_some() || matches!(config.auth, ClientAuth::Open),
        "provide --admin-token-file or BASISDB_ADMIN_TOKEN"
    );
    let layout = spans(&config.split_keys)?;
    ensure!(layout.len() <= MAX_RANGES, "too many ranges for one backup");
    let scheme = if config.tls.is_some() { "https" } else { "http" };
    let http = match &config.tls {
        Some(tls) => HttpClient::with_tls(tls.node_client.clone()),
        None => HttpClient::plaintext(),
    };
    let mut clients = Vec::new();
    for addr in config.client_peers.values() {
        let endpoint = format!("{scheme}://{addr}").parse()?;
        let mut client = ClientConfig::new(endpoint).with_default_timeout(Duration::from_secs(600));
        if let Some(token) = token {
            client = client.with_default_header(AUTHORIZATION, token.header());
        }
        clients.push(AdminServiceClient::new(http.clone(), client));
    }
    ensure!(!clients.is_empty(), "no source client addresses are configured");
    let request =
        |range_id| BackupRequest { backup_id: id.to_owned(), range_id, ..Default::default() };
    for (range, _) in &layout {
        let mut result = None;
        for client in &clients {
            match client.backup(request(range.0)).await {
                Ok(_) => {
                    result = Some(Ok(()));
                    break;
                }
                Err(error) if retryable(&error) => result = Some(Err(error)),
                Err(error) => return Err(error.into()),
            }
        }
        result
            .context("no source client addresses are configured")?
            .with_context(|| format!("capturing range {range}"))?;
    }
    let mut error = None;
    for client in &clients {
        match client.backup(request(0)).await {
            Ok(response) => return report(id, &response.into_owned().ranges),
            Err(failed) if retryable(&failed) => error = Some(failed),
            Err(failed) => return Err(failed.into()),
        }
    }
    Err(error.context("no source client addresses are configured")?).context("finalizing backup")
}

fn report(id: &str, ranges: &[BackupRange]) -> Result<String> {
    Ok(serde_json::to_string(&serde_json::json!({ "backupId": id, "ranges": ranges }))?)
}

fn retryable(error: &ConnectError) -> bool {
    matches!(
        error.code,
        ErrorCode::FailedPrecondition
            | ErrorCode::Unavailable
            | ErrorCode::Aborted
            | ErrorCode::ResourceExhausted
            | ErrorCode::DeadlineExceeded
    )
}
