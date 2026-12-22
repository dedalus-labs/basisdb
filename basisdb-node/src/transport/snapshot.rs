//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Snapshot transfer (dissertation chapter 5). The first chunk's header is
//! one JSON line naming the range, the sender, its advertised Raft address and
//! its term. Separate-volume snapshots authenticate metadata first, then each
//! object with the same context and its frame number. Legacy streams retain
//! one signature over the complete snapshot.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use basisdb_proto::generated::basisdb::raft::v1::SnapshotChunk;
use basisdb_storage::{CheckpointFile, RunCheckpoint};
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Envelope {
    range: RangeId,
    from: NodeId,
    /// Where the receiver replies while it has no route to the sender's slot.
    raft_addr: SocketAddr,
    term: Term,
    #[serde(skip_serializing_if = "Option::is_none")]
    bundle: Option<snapshot::Bundle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    objects: Option<snapshot::Bundle>,
    #[serde(default)]
    frame: u64,
}

#[derive(Debug, Error)]
enum IncomingError {
    #[error("snapshot receive stalled for {SNAPSHOT_IDLE_TIMEOUT:?}")]
    Stalled(#[from] tokio::time::error::Elapsed),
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
            IncomingError::Stalled(_) => ErrorCode::DeadlineExceeded,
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
            let envelope = Envelope {
                range,
                from,
                raft_addr: transport.raft_addr,
                term,
                bundle: None,
                objects: None,
                frame: 0,
            };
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
    let mut marker = Vec::new();
    let mut payload = None;
    if let Some(root) = local {
        let (bundle, files, image, checkpoint) = snapshot::Bundle::files(&mut file, root).await?;
        envelope.objects = Some(bundle);
        objects = files;
        marker = image;
        payload = checkpoint;
    }
    let (chunks, mut body) = mpsc::channel(1);
    let upload = async move {
        let mut objects = objects.into_iter();
        if let Some(first) = objects.next() {
            file = File::open(first).await.context("opening snapshot manifest")?;
        }
        loop {
            let prefix = std::mem::take(&mut marker);
            send_frame(transport, &envelope, prefix.as_slice().chain(&mut file), &chunks).await?;
            let next = if let Some(next) = objects.next() {
                next
            } else {
                let Some(payload) = payload.as_mut().filter(|file| file.bytes > 0) else {
                    break;
                };
                let root = local.context("payload without a local repository")?;
                let CheckpointFile { bytes: remaining, sha256 } = payload;
                let path = root.join(RunCheckpoint::payload_path(sha256));
                let bytes = fs_err::tokio::read(&path).await?;
                *sha256 = RunCheckpoint::next_payload(&bytes, sha256, remaining)?;
                path
            };
            file = File::open(next).await.context("opening snapshot object")?;
            envelope.frame += 1;
        }
        Ok::<_, anyhow::Error>(())
    };
    let call = async {
        let chunks = futures_util::stream::poll_fn(move |cx| body.poll_recv(cx));
        let client = client(addr, SNAPSHOT_IDLE_TIMEOUT, transport.tls.clone());
        client.install_snapshot(chunks).await.context("installing snapshot on the peer")
    };
    tokio::try_join!(upload, call)?;
    Ok(())
}

async fn send_frame(
    transport: &PeerTransport,
    envelope: &Envelope,
    mut reader: impl tokio::io::AsyncRead + Unpin,
    chunks: &mpsc::Sender<SnapshotChunk>,
) -> Result<()> {
    let mut header = serde_json::to_vec(envelope).context("encoding snapshot header")?;
    header.push(b'\n');
    let mut signer = transport.key.signer().context("signing Raft snapshot")?;
    signer.update(&header);
    offer(chunks, SnapshotChunk { header, ..Default::default() }).await?;
    let mut piece = vec![0; READ_CHUNK_BYTES];
    loop {
        let read = reader.read(&mut piece).await.context("reading snapshot")?;
        if read == 0 {
            break;
        }
        if !transport.snapshot_chunk_delay.is_zero() {
            tokio::time::sleep(transport.snapshot_chunk_delay).await;
        }
        let data = piece[..read].to_vec();
        signer.update(&data);
        offer(chunks, SnapshotChunk { data, ..Default::default() }).await?;
    }
    offer(chunks, SnapshotChunk { signature: signer.finish(), ..Default::default() }).await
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
    let first = next_chunk(&mut chunks).await?.ok_or(IncomingError::MissingEnvelope)?;
    let range = parse_envelope(first.view().header)?.range;
    let runtime = &ranges.get(range).ok_or(IncomingError::UnknownRange { range })?.runtime;
    let receive = runtime
        .snapshot_receive
        .clone()
        .try_acquire_owned()
        .map_err(|_| ConnectError::resource_exhausted("snapshot receive already active"))?;
    let dir = snapshot::create_dir(&runtime.config().snapshot_dir()).map_err(internal)?;
    let mut incoming = runtime.incoming(&dir);
    incoming.reserve(receive);
    let signer = runtime.config().raft_key.signer().ok_or(IncomingError::Signer)?;
    let mut chunks = futures_util::stream::iter([Ok(first)]).chain(chunks);
    let limit = transfer_limit(runtime.config());
    let envelope = stream_incoming(signer, &mut chunks, incoming.path(), limit).await?;
    if envelope.frame != 0 || (envelope.objects.is_some() && envelope.bundle.is_some()) {
        return Err(IncomingError::Misordered.into());
    }
    let hold = if let Some(bundle) = &envelope.objects {
        let gc = runtime
            .snapshot_gc()
            .ok_or_else(|| internal(snapshot::SnapshotError::StoreMismatch))?;
        let root =
            gc.local_directory().ok_or_else(|| internal(snapshot::SnapshotError::StoreMismatch))?;
        let mut hold = SnapshotGc::acquire(Some(gc.clone()))
            .await
            .map_err(internal)?
            .ok_or_else(|| internal(snapshot::SnapshotError::StoreMismatch))?;
        let mut receiver =
            snapshot::ObjectReceiver::new(bundle, incoming.path(), root).map_err(internal)?;
        fs_err::tokio::remove_file(incoming.path()).await.map_err(internal)?;
        let mut expected = envelope.clone();
        while receiver.pending() {
            expected.frame = expected.frame.checked_add(1).ok_or(IncomingError::Misordered)?;
            let signer = runtime.config().raft_key.signer().ok_or(IncomingError::Signer)?;
            let frame = stream_incoming(signer, &mut chunks, incoming.path(), limit).await?;
            if frame != expected {
                return Err(IncomingError::Misordered.into());
            }
            let (next, received, pin) = tokio::task::spawn_blocking(move || {
                receiver.promote(incoming.path())?;
                Ok::<_, snapshot::SnapshotError>((receiver, incoming, hold))
            })
            .await
            .map_err(internal)?
            .map_err(internal)?;
            receiver = next;
            incoming = received;
            hold = pin;
        }
        if next_chunk(&mut chunks).await?.is_some() {
            return Err(IncomingError::Misordered.into());
        }
        let (received, pin) = tokio::task::spawn_blocking(move || {
            receiver.finish(incoming.path())?;
            Ok::<_, snapshot::SnapshotError>((incoming, hold))
        })
        .await
        .map_err(internal)?
        .map_err(internal)?;
        incoming = received;
        Some(pin)
    } else {
        None
    };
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
    runtime.install_snapshot(message, incoming, envelope.bundle, hold).await.map_err(internal)
}

async fn next_chunk(
    chunks: &mut (impl Stream<Item = Result<InboundChunk, ConnectError>> + Unpin),
) -> Result<Option<InboundChunk>, IncomingError> {
    timeout(SNAPSHOT_IDLE_TIMEOUT, chunks.next()).await?.transpose().map_err(IncomingError::Stream)
}

// The receiver owns the limit. A local snapshot can contain every live
// run of its range plus the manifest, reference and signed envelope.
fn transfer_limit(config: &crate::NodeConfig) -> u64 {
    if config.backend.streams_snapshots() {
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
    while let Some(chunk) = next_chunk(&mut chunks).await? {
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
            if envelope.as_ref().is_some_and(|envelope| envelope.objects.is_some()) {
                break;
            }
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
    use std::future::IntoFuture;

    use basisdb_mvcc::{Events, Txn};
    use basisdb_storage::{Engine, EngineOptions};
    use object_store::local::LocalFileSystem;
    use sha2::{Digest, Sha256};
    use tokio::net::TcpListener;

    use super::*;
    use crate::command::KvState;
    use crate::incarnation::{MemberId, Slot};
    use crate::snapshot::Image;

    /// Invariant: idle receives release staging without preventing legacy transfers.
    /// Witness: old streams and oversized legacy payloads install after body and EOF stalls expire.
    #[tokio::test]
    async fn invariant_legacy_inline_checkpoint_transfer() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let source = directory.path().join("source");
        fs_err::create_dir_all(&source)?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(&source)?);
        let mut engine = Engine::open(store, "replica".into(), EngineOptions::default()).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let mut config = crate::tests::test_config(&directory.path().join("receiver"));
        config.backend = crate::Backend::default();
        config.join = true;
        config.store.max_bytes = 1 << 20;
        config.raft_addr = address;
        config.peers.insert(Slot(0), address);
        let sender = MemberId::first(Slot(1)).node();
        let (ranges, runtime, state) = Ranges::open_first(&config).await?;
        let mut tasks = tokio::task::JoinSet::new();
        tasks
            .spawn(axum::serve(listener, crate::transport::raft_app(ranges.clone())).into_future());
        let driver = runtime.clone();
        let mut drivers = tokio::task::JoinSet::new();
        drivers.spawn(async move { driver.run().await });
        let transport = PeerTransport::new(config.raft_key.clone(), address, Duration::ZERO, None);
        let node = dedalus_raft::RaftNode::new(
            crate::raft_config(Slot(1)),
            &[sender, runtime.member().node()],
        );
        for (index, length) in [(1, 7), (2, (72 << 20) + 17)] {
            let mut meta = node.snapshot_meta().clone();
            meta.index = index;
            meta.term = 1;
            let document = format!("{{\"payload\":\"{}\"}}", "x".repeat(length));
            let mut data = KvState::default();
            data.applied = index;
            data.tables.insert("docs".into(), vec![document.clone()]);
            engine.apply(index, Txn::default(), Events::Skip).await?;
            let payload = postcard::to_stdvec(&(meta.clone(), data))?;
            let flush = engine.freeze_checkpoint(index, payload)?.write().await?;
            engine.install_flush(flush).await?;
            assert_eq!(engine.manifest().runs, []);
            let path = source.join(format!("replica/manifests/{:020}", engine.manifest().sequence));
            let bytes = fs_err::read(path)?;
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            assert!(RunCheckpoint::decode(&bytes, &digest)?.checkpoint_file.is_none());
            let legacy = source.join(RunCheckpoint::manifest_path(&digest));
            fs_err::create_dir_all(legacy.parent().context("manifest parent")?)?;
            fs_err::write(&legacy, &bytes)?;
            let marker = snapshot::write_temp(&source, &Image::reference(meta, digest))?;
            let original = fs_err::read(&marker)?;
            let mut envelope = Envelope {
                range: RangeId(1),
                from: sender,
                raft_addr: address,
                term: 1,
                bundle: None,
                objects: None,
                frame: 0,
            };
            let bundle: snapshot::Bundle = serde_json::from_value(serde_json::json!({
                "marker": original.len(), "manifest": bytes.len()
            }))?;
            let (quiet, mut body) = mpsc::channel(4);
            if index == 1 {
                let mut idle = envelope.clone();
                idle.objects = Some(bundle.clone());
                send_frame(
                    &transport,
                    &idle,
                    [original.as_slice(), bytes.as_slice()].concat().as_slice(),
                    &quiet,
                )
                .await?;
            } else {
                let mut header = serde_json::to_vec(&envelope)?;
                header.push(b'\n');
                quiet.send(SnapshotChunk { header, ..Default::default() }).await?;
            }
            let (waiting, entered) = tokio::sync::oneshot::channel();
            let mut waiting = Some(waiting);
            let stream = futures_util::stream::poll_fn(move |cx| {
                let next = body.poll_recv(cx);
                if next.is_pending()
                    && let Some(waiting) = waiting.take()
                {
                    let _ = waiting.send(());
                }
                next.map(|chunk| chunk.map(|chunk| Ok(InboundChunk::from_message(&chunk))))
            });
            let mut idle = Box::pin(receive(&ranges, Box::pin(stream)));
            tokio::select! {
                result = &mut idle => anyhow::bail!("quiet receive ended early: {result:?}"),
                result = entered => result?,
            }
            assert_eq!(runtime.snapshot_receive.available_permits(), 0);
            tokio::time::pause();
            tokio::time::advance(SNAPSHOT_IDLE_TIMEOUT).await;
            let expired = timeout(SNAPSHOT_IDLE_TIMEOUT, idle).await;
            tokio::time::resume();
            assert_eq!(expired?.unwrap_err().code, ErrorCode::DeadlineExceeded);
            assert_eq!(runtime.snapshot_receive.available_permits(), 1);
            let lock = fs_err::File::open(
                config.for_range(RangeId(1)).run_directory().join("shared/collection.lock"),
            )?;
            lock.file().try_lock()?;
            drop(lock);
            envelope.term = runtime.status().borrow().term.max(1);
            if index == 1 {
                envelope.bundle = Some(bundle);
                let path = source.join("legacy.bundle");
                fs_err::write(&path, [original.as_slice(), bytes.as_slice()].concat())?;
                post_snapshot(&transport, address, envelope, &path, None).await?;
            } else {
                assert!(bytes.len() as u64 > transfer_limit(&config));
                post_snapshot(&transport, address, envelope, &marker, Some(&source)).await?;
            }
            crate::tests::until(&[&runtime], || async {
                Ok(state.read().await.snapshots_installed >= index)
            })
            .await?;
            assert_eq!(state.read().await.tables["docs"], [document]);
            assert_eq!(fs_err::read(&marker)?, original);
            assert_eq!(fs_err::read(&legacy)?, bytes);
            drop(quiet);
        }
        Ok(())
    }

    #[test]
    fn local_transfer_admits_a_full_range_plus_metadata() {
        let mut config = crate::tests::test_config(Path::new("."));
        config.store.max_bytes = 64 << 30;
        config.backend = crate::Backend::default();
        let expected = config.store.max_bytes + snapshot::Bundle::MAX_METADATA;
        assert_eq!(transfer_limit(&config), expected + MAX_ENVELOPE_BYTES as u64);
        config.backend = crate::Backend::Memory;
        assert_eq!(transfer_limit(&config), MAX_IMAGE_BYTES);
    }
}
