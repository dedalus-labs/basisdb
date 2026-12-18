//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Ranges: the keyspace cut at split keys, each span its own Raft group.
//!
//! A node hosts one runtime per range, each with its own log, snapshot and
//! store under `ranges/<id>/` in the data directory. Every range shares the
//! node's identity and peer transport. A call is served by the one range
//! holding all of its keys.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound;
use std::path::Path;
use std::sync::{Arc, RwLock as SyncRwLock};

use basisdb_mvcc::KeyRange;
use basisdb_proto::generated::basisdb::kv::v1::CrossRange;
use connectrpc::{ConnectError, ErrorDetail};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;
use tracing::info;

use crate::command::KvState;
use crate::config::{NodeConfig, RAFT_DIR, RANGES_DIR};
use crate::directory::{Descriptor, Directory, DirectoryError, RouteHint};
use crate::incarnation::digest;
use crate::metrics::Metrics;
use crate::runtime::{RaftRuntime, RuntimeError};
use crate::tables::SegmentCache;
use crate::transport::PeerTransport;

/// The Connect type name of the detail on every cross-range refusal.
const CROSS_RANGE_TYPE: &str = "basisdb.kv.v1.CrossRange";

/// A range's identity, numbered from 1 in key order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct RangeId(pub(crate) u64);

pub(crate) const META_RANGE: RangeId = RangeId(0);
pub(crate) const CHILD_DESCRIPTOR: &str = "child-descriptor";

impl fmt::Display for RangeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The keys `[start, end)` one range holds. The last range has no end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Span {
    pub(crate) start: Vec<u8>,
    pub(crate) end: Option<Vec<u8>>,
}

impl Span {
    /// Whether every key of `range` is in this span.
    pub(crate) fn covers(&self, range: &KeyRange) -> bool {
        let starts_inside = match &range.0 {
            Bound::Included(start) | Bound::Excluded(start) => start >= &self.start,
            Bound::Unbounded => self.start.is_empty(),
        };
        let ends_inside = match (&range.1, &self.end) {
            (_, None) => true,
            (Bound::Unbounded, Some(_)) => false,
            (Bound::Included(last), Some(end)) => last < end,
            (Bound::Excluded(last), Some(end)) => last <= end,
        };
        starts_inside && ends_inside
    }
}

#[derive(Debug, Error)]
pub(crate) enum RangeError {
    #[error("cluster.split_keys must be non-empty and strictly increasing; {key:?} is not")]
    UnorderedSplit { key: String },
    #[error(
        "{} holds Raft state from before ranges; move raft/, snapshot/ and tables/ into {}",
        data_dir.display(),
        data_dir.join(RANGES_DIR).join("1").display()
    )]
    LegacyLayout { data_dir: std::path::PathBuf },
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error(transparent)]
    Directory(#[from] DirectoryError),
}

/// One range's runtime and the state it applies to.
pub(crate) struct Range {
    pub(crate) id: RangeId,
    pub(crate) span: Span,
    pub(crate) runtime: Arc<RaftRuntime>,
    pub(crate) state: Arc<RwLock<KvState>>,
    pub(crate) tables: Arc<SegmentCache>,
}

/// Every range this node hosts, in key order, covering the whole keyspace.
pub(crate) struct Ranges {
    hosted: SyncRwLock<BTreeMap<RangeId, Arc<Range>>>,
    first: Arc<Range>,
    bootstrap: Directory,
    directory: SyncRwLock<Option<Directory>>,
    meta: Option<Arc<Range>>,
    transport: Arc<PeerTransport>,
    metrics: Arc<Metrics>,
    config: NodeConfig,
    boot: crate::incarnation::Boot,
}

impl Ranges {
    /// Open one runtime per span of `config.split_keys`, every one as the
    /// member that one boot decision names from all their stored states.
    /// Nothing votes or acks before this returns.
    pub(crate) async fn open(config: &NodeConfig) -> Result<Self, RangeError> {
        Self::open_ranges(config, true).await
    }

    async fn open_ranges(config: &NodeConfig, with_meta: bool) -> Result<Self, RangeError> {
        let mut spans = spans(&config.split_keys)?;
        let last_static_id = spans.last().map_or(META_RANGE, |(id, _)| *id);
        let bootstrap = Directory::new(spans.iter().map(|(id, span)| Descriptor {
            id: *id,
            generation: 1,
            span: span.clone(),
        }))?;
        let data_dir = Path::new(config.storage.data_dir.as_str());
        if data_dir.join(RAFT_DIR).exists() {
            return Err(RangeError::LegacyLayout { data_dir: data_dir.to_path_buf() });
        }
        if with_meta {
            let children = child_descriptors(config)?;
            spans.extend(children.into_iter().map(|d| (d.id, d.span)));
            spans.sort_by_key(|(id, _)| *id);
        }
        let transport = Arc::new(PeerTransport::new(
            config.raft_key.clone(),
            config.raft_addr,
            config.snapshot_chunk_delay,
            config.tls.as_ref().map(|tls| tls.node_client.clone()),
        ));
        let metrics = Arc::new(Metrics::new());
        let range_config = |id| {
            let mut range = config.for_range(id);
            if id > last_static_id {
                range.join = true;
            }
            range
        };
        let mut states = spans
            .iter()
            .map(|(id, _)| RaftRuntime::stored_state(&range_config(*id)))
            .collect::<Result<Vec<_>, _>>()?;
        let meta_config = with_meta.then(|| config.for_range(META_RANGE));
        // A disk predating the metadata group vouched for just its data ranges.
        if let Some(meta) = &meta_config
            && meta.raft_dir().exists()
        {
            states.push(RaftRuntime::stored_state(meta)?);
        }
        let boot =
            config.durability.boot(config.slot, &states).await.map_err(RuntimeError::from)?;
        let mut hosted = BTreeMap::new();
        for (id, span) in spans {
            let range = open_range(range_config(id), id, span, &transport, &metrics, boot).await?;
            hosted.insert(id, Arc::new(range));
        }
        let first = hosted[&RangeId(1)].clone();
        let meta = match meta_config {
            Some(config) => Some(Arc::new(
                open_range(
                    config,
                    META_RANGE,
                    Span { start: Vec::new(), end: None },
                    &transport,
                    &metrics,
                    boot,
                )
                .await?,
            )),
            None => None,
        };
        let directory = SyncRwLock::new(meta.is_none().then(|| bootstrap.clone()));
        Ok(Self {
            hosted: SyncRwLock::new(hosted),
            first,
            bootstrap,
            directory,
            meta,
            transport,
            metrics,
            config: config.clone(),
            boot,
        })
    }

    /// Open newly materialized local children after the parent has applied
    /// its split. The same child markers are included in boot discovery.
    pub(crate) async fn start_children(&self) -> Result<(), RangeError> {
        let mut children = child_descriptors(&self.config)?
            .into_iter()
            .map(|descriptor| (descriptor.id, (descriptor, false)))
            .collect::<BTreeMap<_, _>>();
        for descriptor in self.descriptors() {
            if self.get(descriptor.id).is_none() {
                children.entry(descriptor.id).or_insert((descriptor, true));
            }
        }
        for (_, (descriptor, uninitialized)) in children {
            if self.get(descriptor.id).is_some() {
                continue;
            }
            let mut config = self.config.for_range(descriptor.id);
            if uninitialized {
                crate::runtime::split::save_descriptor_marker(
                    Path::new(config.storage.data_dir.as_str()),
                    &descriptor,
                )?;
            }
            config.join = true;
            let range = Arc::new(
                open_range(
                    config,
                    descriptor.id,
                    descriptor.span,
                    &self.transport,
                    &self.metrics,
                    self.boot,
                )
                .await?,
            );
            self.hosted
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(descriptor.id, range.clone());
            tokio::spawn(async move {
                if let Err(error) = range.runtime.clone().run().await {
                    tracing::error!(%error, range = %range.id, "child range runtime failed");
                }
            });
        }
        Ok(())
    }

    pub(crate) fn meta(&self) -> Option<&Range> {
        self.meta.as_deref()
    }

    pub(crate) fn bootstrap(&self) -> &Directory {
        &self.bootstrap
    }

    pub(crate) fn install_directory(&self, directory: Directory) -> Result<(), ConnectError> {
        *self
            .directory
            .write()
            .map_err(|_| ConnectError::internal("range directory lock failed"))? = Some(directory);
        Ok(())
    }

    pub(crate) fn all(&self) -> impl Iterator<Item = Arc<Range>> + use<> {
        self.iter().chain(self.meta.clone())
    }

    /// Persist every range's Raft state and vouch for all of it at once in the
    /// incarnation counter, so the next boot resumes every range or none.
    pub(crate) async fn shutdown(&self, config: &NodeConfig) -> Result<(), RuntimeError> {
        let mut states = Vec::new();
        for range in self.all() {
            states.push(range.runtime.flush().await?);
        }
        let member = self.first().runtime.member();
        config.durability.release(member, &digest(&states)?).await?;
        info!(%member, ranges = states.len(), "recorded a clean shutdown");
        Ok(())
    }

    pub(crate) fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    pub(crate) fn transport(&self) -> &PeerTransport {
        &self.transport
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = Arc<Range>> + use<> {
        let ranges = self.hosted.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        ranges.values().cloned().collect::<Vec<_>>().into_iter()
    }

    pub(crate) fn live(&self) -> impl Iterator<Item = Arc<Range>> + use<> {
        let directory = self.directory.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*directory {
            Some(directory) => directory
                .descriptors()
                .filter_map(|descriptor| self.get(descriptor.id))
                .collect::<Vec<_>>(),
            None => self.iter().collect(),
        }
        .into_iter()
    }

    /// The range holding the empty key, which serves calls that name no key.
    pub(crate) fn first(&self) -> &Range {
        &self.first
    }

    pub(crate) fn get(&self, id: RangeId) -> Option<Arc<Range>> {
        if id == META_RANGE {
            return self.meta.clone();
        }
        self.hosted.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(&id).cloned()
    }

    /// The range a call names by id, where 0, protobuf's default, is the first.
    pub(crate) fn select(&self, id: u64) -> Result<Arc<Range>, ConnectError> {
        if id == 0 {
            return Ok(self.first.clone());
        }
        self.get(RangeId(id))
            .ok_or_else(|| ConnectError::not_found(format!("this node hosts no range {id}")))
    }

    pub(crate) fn for_key(&self, key: &[u8]) -> Result<Arc<Range>, ConnectError> {
        let id = self.with_descriptor(key, |descriptor| Ok(descriptor.id))?;
        self.get(id)
            .ok_or_else(|| ConnectError::unavailable("this node does not host the owning range"))
    }

    fn with_descriptor<T>(
        &self,
        key: &[u8],
        use_descriptor: impl FnOnce(&Descriptor) -> Result<T, ConnectError>,
    ) -> Result<T, ConnectError> {
        let directory = self
            .directory
            .read()
            .map_err(|_| ConnectError::internal("range directory lock failed"))?;
        let directory = directory
            .as_ref()
            .ok_or_else(|| ConnectError::unavailable("range directory is not ready"))?;
        let descriptor = directory
            .lookup(key)
            .ok_or_else(|| ConnectError::internal("no descriptor covers the key"))?;
        use_descriptor(descriptor)
    }

    pub(crate) fn check_route(
        &self,
        range: &Range,
        hint: Option<RouteHint>,
    ) -> Result<(), ConnectError> {
        match hint {
            Some(hint) => self.with_descriptor(&range.span.start, |current| hint.check(current)),
            None => Ok(()),
        }
    }

    /// A directory follower can learn a publication before its local data
    /// follower applies the handoff. The directory alone cannot grant reads.
    pub(crate) fn check_committed_route(
        &self,
        range: &Range,
        state: &KvState,
    ) -> Result<(), ConnectError> {
        self.with_descriptor(&range.span.start, |current| {
            let owns = state.topology.owner.as_ref().map_or_else(
                || current.id == range.id && current.span == range.span,
                |owner| owner == current,
            );
            if owns && state.topology.retired.is_none() {
                Ok(())
            } else {
                Err(ConnectError::unavailable("range ownership is changing"))
            }
        })
    }

    pub(crate) fn generation(&self, range: &Range) -> u64 {
        self.with_descriptor(&range.span.start, |d| {
            Ok(if d.id == range.id { d.generation } else { 0 })
        })
        .unwrap_or(0)
    }

    pub(crate) fn descriptors(&self) -> Vec<Descriptor> {
        self.directory
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or_else(Vec::new, |dir| dir.descriptors().cloned().collect())
    }

    pub(crate) fn descriptor(&self, range: &Range) -> Option<Descriptor> {
        self.with_descriptor(&range.span.start, |d| Ok(d.clone())).ok().filter(|d| d.id == range.id)
    }

    /// The one range holding every key of `range`, or a typed refusal naming the ranges it spans.
    pub(crate) fn for_span(&self, range: &KeyRange) -> Result<Arc<Range>, ConnectError> {
        let start: &[u8] = match &range.0 {
            Bound::Included(key) | Bound::Excluded(key) => key,
            Bound::Unbounded => &[],
        };
        let holder = self.for_key(start)?;
        if self.with_descriptor(start, |descriptor| Ok(descriptor.span.covers(range)))? {
            return Ok(holder);
        }
        let directory = self
            .directory
            .read()
            .map_err(|_| ConnectError::internal("range directory lock failed"))?;
        let directory = directory
            .as_ref()
            .ok_or_else(|| ConnectError::unavailable("range directory is not ready"))?;
        Err(cross_range(directory.descriptors().filter(|d| overlaps(&d.span, range)).map(|d| d.id)))
    }

    /// The one range holding every key in `keys`; the first range when there are none.
    pub(crate) fn for_keys<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a KeyRange>,
    ) -> Result<Arc<Range>, ConnectError> {
        let mut held: Option<Arc<Range>> = None;
        for keys in keys {
            let range = self.for_span(keys)?;
            match &held {
                Some(holder) if holder.id != range.id => {
                    return Err(cross_range([holder.id, range.id].into_iter()));
                }
                _ => held = Some(range),
            }
        }
        Ok(held.unwrap_or_else(|| self.first.clone()))
    }
}

fn child_descriptors(config: &NodeConfig) -> Result<Vec<Descriptor>, RangeError> {
    let home = Path::new(config.storage.data_dir.as_str()).join(RANGES_DIR);
    let entries = match fs_err::read_dir(home) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(RuntimeError::Snapshot(crate::snapshot::SnapshotError::Io(error)).into());
        }
    };
    let mut descriptors = Vec::new();
    for entry in entries {
        let path = entry
            .map_err(crate::snapshot::SnapshotError::Io)
            .map_err(RuntimeError::from)?
            .path()
            .join(CHILD_DESCRIPTOR);
        let bytes = match fs_err::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(
                    RuntimeError::Snapshot(crate::snapshot::SnapshotError::Io(error)).into()
                );
            }
        };
        descriptors.push(postcard::from_bytes(&bytes).map_err(RuntimeError::RunCheckpointCodec)?);
    }
    Ok(descriptors)
}

async fn open_range(
    config: NodeConfig,
    id: RangeId,
    span: Span,
    transport: &Arc<PeerTransport>,
    metrics: &Metrics,
    boot: crate::incarnation::Boot,
) -> Result<Range, RuntimeError> {
    let state = Arc::new(RwLock::new(KvState::with_feed(config.store.watch_buffer)));
    let runtime = RaftRuntime::open(
        config,
        state.clone(),
        id,
        transport.clone(),
        metrics.proposals(id),
        boot,
    )
    .await?;
    let tables = Arc::new(SegmentCache::new(runtime.config().tables_dir()));
    Ok(Range { id, span, runtime: Arc::new(runtime), state, tables })
}

/// Cut the keyspace at `split_keys`, numbering the spans from 1.
pub(crate) fn spans(split_keys: &[Vec<u8>]) -> Result<Vec<(RangeId, Span)>, RangeError> {
    let mut spans = Vec::with_capacity(split_keys.len() + 1);
    let mut start = Vec::new();
    for key in split_keys {
        if key <= &start {
            return Err(RangeError::UnorderedSplit { key: String::from_utf8_lossy(key).into() });
        }
        let id = RangeId(spans.len() as u64 + 1);
        let span_start = std::mem::replace(&mut start, key.clone());
        spans.push((id, Span { start: span_start, end: Some(key.clone()) }));
    }
    spans.push((RangeId(spans.len() as u64 + 1), Span { start, end: None }));
    Ok(spans)
}

fn overlaps(span: &Span, range: &KeyRange) -> bool {
    let after_start = match (&range.1, span.start.as_slice()) {
        (Bound::Unbounded, _) => true,
        (Bound::Included(last), start) => last.as_slice() >= start,
        (Bound::Excluded(last), start) => last.as_slice() > start,
    };
    let before_end = match (&range.0, &span.end) {
        (_, None) | (Bound::Unbounded, _) => true,
        (Bound::Included(first) | Bound::Excluded(first), Some(end)) => first < end,
    };
    after_start && before_end
}

/// Refuse a call whose keys lie in more than one range, naming them as a typed detail.
fn cross_range(ranges: impl Iterator<Item = RangeId>) -> ConnectError {
    let range_ids: Vec<u64> = ranges.map(|range| range.0).collect();
    let names: Vec<String> = range_ids.iter().map(ToString::to_string).collect();
    let message = format!(
        "the keys of this call lie in ranges {}; a call may touch one range",
        names.join(", ")
    );
    let detail = CrossRange { range_ids, ..Default::default() };
    let mut error_detail = ErrorDetail::from_message(CROSS_RANGE_TYPE, &detail);
    error_detail.debug = serde_json::to_value(&detail).ok();
    ConnectError::invalid_argument(message).with_detail(error_detail)
}

#[cfg(test)]
impl Ranges {
    /// Open `config`'s ranges for a test that drives the first one directly.
    pub(crate) async fn open_first(
        config: &NodeConfig,
    ) -> Result<(Arc<Self>, Arc<RaftRuntime>, Arc<RwLock<KvState>>), RangeError> {
        let ranges = Arc::new(Self::open_ranges(config, false).await?);
        let first = ranges.first();
        let (runtime, state) = (first.runtime.clone(), first.state.clone());
        Ok((ranges, runtime, state))
    }
}
