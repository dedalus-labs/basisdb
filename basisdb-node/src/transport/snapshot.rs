//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Snapshot transfer (dissertation chapter 5). The first chunk's header is
//! one JSON line naming the range, the sender, its advertised Raft address and
//! its term. The body is the leader's `snapshot/current` followed, on separate
//! volumes, by its manifest and run files. The final signature covers it all.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use basisdb_proto::generated::basisdb::raft::v1::SnapshotChunk;
use connectrpc::{ConnectError, ErrorCode, InboundStream};
use dedalus_raft::raft::{InstallSnapshotRequest, Message, Payload};
use dedalus_raft::{NodeId, SnapshotOutcome, Term};
use fs_err::tokio::File;
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};
use tracing::{info, warn};

use super::{PeerTransport, client};
use crate::auth::RaftSigner;
use crate::range::{RangeId, Ranges};
use crate::runtime::snapshot_gc::SnapshotGc;
use crate::snapshot;

/// A transfer has no overall deadline, since a large snapshot may take minutes. Only a stall fails it.
const SNAPSHOT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_IMAGE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const MAX_ENVELOPE_BYTES: usize = 1024;
const READ_CHUNK_BYTES: usize = 64 * 1024;
/// The largest chunk: a header, a full read or a signature, and protobuf framing.
pub(super) const MAX_CHUNK_BYTES: usize = READ_CHUNK_BYTES + MAX_ENVELOPE_BYTES;

type InboundChunk = connectrpc::StreamMessage<SnapshotChunk>;

#[derive(Debug, Serialize, Deserialize)]
struct Envelope {
    range: RangeId,
    from: NodeId,
    /// Where the receiver replies while it has no route to the sender's slot.
    raft_addr: SocketAddr,
    term: Term,
    #[serde(skip_serializing_if = "Option::is_none")]
    bundle: Option<snapshot::Bundle>,
}

#[derive(Debug, Error)]
enum IncomingError {
    #[error("snapshot stream could not be read")]
    Stream(#[source] ConnectError),
    #[error("snapshot file I/O failed")]
    Io(#[from] io::Error),
    #[error("snapshot transfer exceeds {limit} bytes")]
    TooLarge { limit: u64 },
    #[error("snapshot header line exceeds {MAX_ENVELOPE_BYTES} bytes")]
    EnvelopeTooLarge,
    #[error("snapshot stream does not open with a header line")]
    MissingEnvelope,
    #[error("snapshot header line is not a range, sender, Raft address and term")]
    InvalidEnvelope(#[source] serde_json::Error),
    #[error("snapshot is for range {range}, which this node does not host")]
    UnknownRange { range: RangeId },
    #[error("snapshot stream carries a chunk after its signature or a second header")]
    Misordered,
    #[error("invalid Raft signature")]
    InvalidSignature,
    #[error("Raft key could not start a signature")]
    Signer,
}

impl From<IncomingError> for ConnectError {
    fn from(error: IncomingError) -> Self {
        let code = match &error {
            IncomingError::Io(_) | IncomingError::Signer => ErrorCode::Internal,
            IncomingError::InvalidSignature => ErrorCode::Unauthenticated,
            IncomingError::TooLarge { .. } => ErrorCode::ResourceExhausted,
            IncomingError::Stream(_)
            | IncomingError::EnvelopeTooLarge
            | IncomingError::MissingEnvelope
            | IncomingError::InvalidEnvelope(_)
            | IncomingError::Misordered => ErrorCode::InvalidArgument,
            IncomingError::UnknownRange { .. } => ErrorCode::NotFound,
        };
        Self::new(code, format!("{:#}", anyhow::Error::new(error)))
    }
}

impl PeerTransport {
    /// Stream the snapshot file at `path` to `to` without waiting, then report how it ended.
    pub(crate) fn send_snapshot(
        self: &Arc<Self>,
        range: RangeId,
        to: NodeId,
        from: NodeId,
        term: Term,
        path: PathBuf,
        gc: Option<SnapshotGc>,
    ) {
        let Some(addr) = self.address(to) else {
            warn!(to = to.0, "failed to send Raft snapshot to a node with no known address");
            self.report(range, (to, SnapshotOutcome::Failed));
            return;
        };
        let transport = self.clone();
        tokio::spawn(async move {
            let hold = match SnapshotGc::acquire(gc.clone()).await {
                Ok(hold) => hold,
                Err(error) => {
                    warn!(%error, "could not protect snapshot transfer");
                    transport.report(range, (to, SnapshotOutcome::Failed));
                    return;
                }
            };
            let envelope =
                Envelope { range, from, raft_addr: transport.raft_addr, term, bundle: None };
            let local = gc.as_ref().and_then(SnapshotGc::local_directory);
            let outcome = match post_snapshot(&transport, addr, envelope, &path, local).await {
                Ok(()) => {
                    info!(to = to.0, "sent Raft snapshot");
                    SnapshotOutcome::Delivered
                }
                Err(error) => {
                    warn!(error = %format!("{error:#}"), to = to.0, "failed to send Raft snapshot");
                    SnapshotOutcome::Failed
                }
            };
            transport.report(range, (to, outcome));
            drop(hold);
        });
    }
}

/// Each transfer dials its own connection, so it never queues behind the message stream.
async fn post_snapshot(
    transport: &PeerTransport,
    addr: SocketAddr,
    mut envelope: Envelope,
    path: &Path,
    local: Option<&Path>,
) -> Result<()> {
    let mut file = File::open(path).await.context("opening snapshot")?;
    let mut objects = Vec::new();
    if let Some(root) = local {
        let (bundle, files) = snapshot::Bundle::files(&mut file, root).await?;
        envelope.bundle = Some(bundle);
        objects = files;
    }
    let mut header = serde_json::to_vec(&envelope).context("encoding snapshot header")?;
    header.push(b'\n');
    let mut signer = transport.key.signer().context("signing Raft snapshot")?;
    let (chunks, mut body) = mpsc::channel(1);
    let upload = async move {
        signer.update(&header);
        offer(&chunks, SnapshotChunk { header, ..Default::default() }).await?;
        let mut piece = vec![0; READ_CHUNK_BYTES];
        let mut objects = objects.into_iter();
        loop {
            let read = file.read(&mut piece).await.context("reading snapshot")?;
            if read == 0 {
                let Some(next) = objects.next() else { break };
                file = File::open(next).await.context("opening snapshot object")?;
                continue;
            }
            if !transport.snapshot_chunk_delay.is_zero() {
                tokio::time::sleep(transport.snapshot_chunk_delay).await;
            }
            let data = piece[..read].to_vec();
            signer.update(&data);
            offer(&chunks, SnapshotChunk { data, ..Default::default() }).await?;
        }
        let signature = signer.finish();
        offer(&chunks, SnapshotChunk { signature, ..Default::default() }).await
    };
    let call = async {
        let chunks = futures_util::stream::poll_fn(move |cx| body.poll_recv(cx));
        let client = client(addr, SNAPSHOT_IDLE_TIMEOUT, transport.tls.clone());
        client.install_snapshot(chunks).await.context("installing snapshot on the peer")
    };
    tokio::try_join!(upload, call)?;
    Ok(())
}

/// Hand `chunk` to the request body, failing a transfer that makes no progress
/// for `SNAPSHOT_IDLE_TIMEOUT`.
async fn offer(chunks: &mpsc::Sender<SnapshotChunk>, chunk: SnapshotChunk) -> Result<()> {
    timeout(SNAPSHOT_IDLE_TIMEOUT, chunks.send(chunk))
        .await
        .with_context(|| format!("snapshot transfer stalled for {SNAPSHOT_IDLE_TIMEOUT:?}"))?
        .context("the peer ended the snapshot transfer")
}

pub(super) async fn receive(
    ranges: &Ranges,
    mut chunks: InboundStream<SnapshotChunk>,
) -> Result<(), ConnectError> {
    // The first header names the range; the signature over it is checked with the rest.
    let first = chunks.next().await.ok_or(IncomingError::MissingEnvelope)?;
    let first = first.map_err(IncomingError::Stream)?;
    let range = parse_envelope(first.view().header)?.range;
    let runtime = &ranges.get(range).ok_or(IncomingError::UnknownRange { range })?.runtime;
    let dir = snapshot::create_dir(&runtime.config().snapshot_dir()).map_err(internal)?;
    let incoming = runtime.incoming(&dir);
    let signer = runtime.config().raft_key.signer().ok_or(IncomingError::Signer)?;
    let chunks = futures_util::stream::iter([Ok(first)]).chain(chunks);
    let limit = transfer_limit(runtime.config());
    let envelope = stream_incoming(signer, chunks, incoming.path(), limit).await?;
    let meta = snapshot::read_meta(incoming.path()).map_err(|error| {
        ConnectError::invalid_argument(format!("{:#}", anyhow::Error::new(error)))
    })?;
    let message = Message {
        from: envelope.from,
        to: runtime.member().node(),
        term: envelope.term,
        payload: Payload::InstallSnapshotRequest(InstallSnapshotRequest { meta }),
    };
    runtime
        .validate_message(&message, envelope.raft_addr)
        .map_err(|error| ConnectError::invalid_argument(error.to_string()))?;
    runtime.install_snapshot(message, incoming, envelope.bundle).await.map_err(internal)
}

// The receiver owns the limit. A local snapshot can contain every live
// run of its range plus the manifest, reference and signed envelope.
fn transfer_limit(config: &crate::NodeConfig) -> u64 {
    if config.backend.is_local() {
        let overhead = snapshot::Bundle::MAX_METADATA + MAX_ENVELOPE_BYTES as u64;
        return config.store.max_bytes.saturating_add(overhead);
    }
    MAX_IMAGE_BYTES
}

/// Write the chunks' data to `path`, verifying the signature over every header and data.
/// Figure 5.3 steps 2 to 4 as one stream: Raft sees the request, and checks its term
/// (step 1), only after the whole file is on disk.
async fn stream_incoming(
    mut signer: RaftSigner,
    mut chunks: impl Stream<Item = Result<InboundChunk, ConnectError>> + Unpin,
    path: &Path,
    limit: u64,
) -> Result<Envelope, IncomingError> {
    let mut file = File::create(path).await?;
    let mut envelope = None;
    let mut signature = None;
    let mut remaining = limit;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(IncomingError::Stream)?;
        let chunk = chunk.view();
        if signature.is_some() {
            return Err(IncomingError::Misordered);
        }
        let bytes = chunk.header.len() + chunk.data.len();
        remaining = remaining.checked_sub(bytes as u64).ok_or(IncomingError::TooLarge { limit })?;
        match (&envelope, chunk.header.is_empty()) {
            (None, false) => envelope = Some(parse_envelope(chunk.header)?),
            (None, true) => return Err(IncomingError::MissingEnvelope),
            (Some(_), false) => return Err(IncomingError::Misordered),
            (Some(_), true) => {}
        }
        signer.update(chunk.header);
        signer.update(chunk.data);
        file.write_all(chunk.data).await?;
        if !chunk.signature.is_empty() {
            signature = Some(chunk.signature.to_owned());
        }
    }
    if !signer.verify(signature.as_deref().unwrap_or_default()) {
        return Err(IncomingError::InvalidSignature);
    }
    let envelope = envelope.ok_or(IncomingError::MissingEnvelope)?;
    file.flush().await?;
    file.sync_all().await?;
    Ok(envelope)
}

/// The header is one JSON line. Its newline keeps it from running into the data under the signature.
fn parse_envelope(header: &[u8]) -> Result<Envelope, IncomingError> {
    if header.len() > MAX_ENVELOPE_BYTES {
        return Err(IncomingError::EnvelopeTooLarge);
    }
    let Some(line) = header.strip_suffix(b"\n") else {
        return Err(IncomingError::MissingEnvelope);
    };
    serde_json::from_slice(line).map_err(IncomingError::InvalidEnvelope)
}

fn internal(error: impl std::error::Error + Send + Sync + 'static) -> ConnectError {
    ConnectError::internal(format!("{:#}", anyhow::Error::new(error)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_transfer_admits_a_full_range_plus_metadata() {
        let mut config = crate::tests::test_config(Path::new("."));
        config.store.max_bytes = 64 << 30;
        config.backend = crate::Backend::Disk(crate::Volume::Local);
        let expected = config.store.max_bytes + snapshot::Bundle::MAX_METADATA;
        assert_eq!(transfer_limit(&config), expected + MAX_ENVELOPE_BYTES as u64);
        config.backend = crate::Backend::Memory;
        assert_eq!(transfer_limit(&config), MAX_IMAGE_BYTES);
    }
}
