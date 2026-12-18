//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Ranges: the keyspace cut at split keys, each span its own Raft group.
//!
//! A node hosts one runtime per range, each with its own log, snapshot and
//! store under `ranges/<id>/` in the data directory. Every range shares the
//! node's identity and peer transport. Timestamped requests can coordinate
//! multiple ranges.

use std::fmt;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use basisdb_mvcc::KeyRange;
use basisdb_proto::generated::basisdb::kv::v1::CrossRange;
use basisdb_storage::Span as KeySpan;
use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep, timeout};
use tracing::info;

use crate::command::KvState;
use crate::config::{NodeConfig, RAFT_DIR, RANGES_DIR};
use crate::incarnation::digest;
use crate::metrics::Metrics;
use crate::runtime::{RaftRuntime, RuntimeError};
use crate::tables::SegmentCache;
use crate::transport::{PeerTransport, RangeAnswer, RangeCall};

/// The Connect type name of the detail on every cross-range refusal.
const CROSS_RANGE_TYPE: &str = "basisdb.kv.v1.CrossRange";

/// A range's identity, numbered from 1 in key order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct RangeId(pub(crate) u64);

impl fmt::Display for RangeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The keys `[start, end)` one range holds. The last range has no end.
#[derive(Clone, Debug, PartialEq, Eq)]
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

    /// The part of a normalized request owned by this range.
    fn clip(&self, requested: &KeySpan) -> Option<KeySpan> {
        let owned = KeySpan { start: self.start.clone(), end: self.end.clone() };
        let part = owned.intersect(requested);
        (!part.is_empty()).then_some(part)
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
}

/// One range's runtime and the state it applies to.
pub(crate) struct Range {
    pub(crate) id: RangeId,
    pub(crate) span: Span,
    pub(crate) runtime: Arc<RaftRuntime>,
    pub(crate) state: Arc<RwLock<KvState>>,
    pub(crate) tables: Arc<SegmentCache>,
}

impl Range {
    pub(crate) async fn call(&self, request: RangeCall) -> Result<RangeAnswer, ConnectError> {
        let participant = crate::cross_range::participant(self.id);
        match request {
            RangeCall::Close(revision) => {
                self.runtime.close_to(revision).await?;
                Ok(RangeAnswer::Closed)
            }
            RangeCall::Admit { attempt, part } => {
                if self.runtime.clock.is_none()
                    || !attempt.participants.contains(&participant)
                    || !crate::clock::attempt_slot(attempt.revision)
                    || part.command.txn.key_ranges().iter().any(|keys| !self.span.covers(keys))
                {
                    return Err(ConnectError::failed_precondition("invalid participant admission"));
                }
                let crate::command::KvApplyResult::Admitted(vote) = self
                    .runtime
                    .propose_at(crate::command::KvCommand::Admit { attempt, participant, part }, 0)
                    .await?
                else {
                    return Err(ConnectError::internal("invalid admission result"));
                };
                Ok(RangeAnswer::Admitted(vote))
            }
            RangeCall::Status(attempt) => {
                self.runtime.read_barrier().await?;
                let state = self.state.read().await;
                if let Some(decided) = state.cross.decided.get(&attempt.id) {
                    if decided.attempt != attempt {
                        return Err(ConnectError::invalid_argument("attempt identity mismatch"));
                    }
                    return Ok(RangeAnswer::Decided(decided.clone()));
                }
                if attempt.revision < state.read_store().watermark() {
                    return Ok(RangeAnswer::Compacted);
                }
                let status = state
                    .cross
                    .admitted
                    .status(&attempt)
                    .map_err(|error| crate::cross_range::admission_error(&error))?;
                Ok(RangeAnswer::Status(status))
            }
            RangeCall::Compare(attempt) => {
                self.runtime.read_barrier().await?;
                let state = self.state.read().await;
                state.part_at(&attempt)?;
                let result = state.evaluate_cross(&attempt).await;
                Ok(RangeAnswer::Compared(crate::cross_range::semantic_answer(result)?))
            }
            RangeCall::Preflight { attempt, succeeded } => {
                self.runtime.read_barrier().await?;
                let state = self.state.read().await;
                state.part_at(&attempt)?;
                let result = state.preflight_cross(&attempt, succeeded).await;
                Ok(RangeAnswer::Preflight(crate::cross_range::semantic_answer(result)?))
            }
            RangeCall::Decide { attempt, decision } => {
                if self.runtime.clock.is_none() || !attempt.participants.contains(&participant) {
                    return Err(ConnectError::failed_precondition("invalid participant decision"));
                }
                let crate::command::KvApplyResult::Decided(decided) = self
                    .runtime
                    .propose_at(crate::command::KvCommand::Decide { attempt, decision }, 0)
                    .await?
                else {
                    return Err(ConnectError::internal("invalid decision result"));
                };
                Ok(RangeAnswer::Decided(decided))
            }
            RangeCall::Claim { client, sequence, attempt, replace } => {
                self.session_request(
                    client,
                    crate::command::KvCommand::ClaimRequest { client, sequence, attempt, replace },
                )
                .await
            }
            RangeCall::Complete { client, sequence, attempt, receipt } => {
                self.session_request(
                    client,
                    crate::command::KvCommand::CompleteRequest {
                        client,
                        sequence,
                        attempt,
                        receipt,
                    },
                )
                .await
            }
            RangeCall::Certify(attempt) => {
                if self.runtime.clock.is_none() || !attempt.participants.contains(&participant) {
                    return Err(ConnectError::failed_precondition(
                        "invalid participant certificate",
                    ));
                }
                self.runtime.propose_at(crate::command::KvCommand::Certify(attempt), 0).await?;
                Ok(RangeAnswer::Certified)
            }
        }
    }

    async fn session_request(
        &self,
        client: u64,
        command: crate::command::KvCommand,
    ) -> Result<RangeAnswer, ConnectError> {
        if self.runtime.clock.is_none() || client >> 32 != self.id.0 {
            return Err(ConnectError::failed_precondition("session belongs to a different range"));
        }
        match self.runtime.propose_at(command, 0).await? {
            crate::command::KvApplyResult::SessionRequest(request) => {
                Ok(RangeAnswer::SessionRequest(request))
            }
            _ => Err(ConnectError::internal("unexpected session request result")),
        }
    }
}

/// Every range this node hosts, in key order, covering the whole keyspace.
pub(crate) struct Ranges {
    /// In key order, the first starting at the empty key.
    hosted: Vec<Range>,
    transport: Arc<PeerTransport>,
    metrics: Arc<Metrics>,
}

impl Ranges {
    /// Open one runtime per span of `config.split_keys`, every one as the
    /// member that one boot decision names from all their stored states.
    /// Nothing votes or acks before this returns.
    pub(crate) async fn open(config: &NodeConfig) -> Result<Self, RangeError> {
        let spans = spans(&config.split_keys)?;
        let data_dir = Path::new(config.storage.data_dir.as_str());
        if data_dir.join(RAFT_DIR).exists() {
            return Err(RangeError::LegacyLayout { data_dir: data_dir.to_path_buf() });
        }
        let clock = crate::clock::Clock::open(config).map_err(RuntimeError::from)?.map(Arc::new);
        let transport = Arc::new(PeerTransport::new(
            config.raft_key.clone(),
            config.raft_addr,
            config.snapshot_chunk_delay,
            config.tls.as_ref().map(|tls| tls.node_client.clone()),
        ));
        let metrics = Arc::new(Metrics::new());
        let states = spans
            .iter()
            .map(|(id, _)| RaftRuntime::stored_state(&config.for_range(*id)))
            .collect::<Result<Vec<_>, _>>()?;
        let boot =
            config.durability.boot(config.slot, &states).await.map_err(RuntimeError::from)?;
        let mut ranges = Vec::with_capacity(spans.len());
        for (id, span) in spans {
            let range_config = config.for_range(id);
            let state = Arc::new(RwLock::new(KvState::with_feed(config.store.watch_buffer)));
            let runtime = RaftRuntime::open(
                range_config,
                state.clone(),
                id,
                transport.clone(),
                metrics.proposals(id),
                boot,
                clock.clone(),
            )
            .await?;
            let tables = Arc::new(SegmentCache::new(runtime.config().tables_dir()));
            ranges.push(Range { id, span, runtime: Arc::new(runtime), state, tables });
        }
        Ok(Self { hosted: ranges, transport, metrics })
    }

    /// Persist every range's Raft state and vouch for all of it at once in the
    /// incarnation counter, so the next boot resumes every range or none.
    pub(crate) async fn shutdown(&self, config: &NodeConfig) -> Result<(), RuntimeError> {
        let mut states = Vec::with_capacity(self.hosted.len());
        for range in &self.hosted {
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

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Range> {
        self.hosted.iter()
    }

    /// The range holding the empty key, which serves calls that name no key.
    pub(crate) fn first(&self) -> &Range {
        &self.hosted[0]
    }

    pub(crate) fn get(&self, id: RangeId) -> Option<&Range> {
        self.hosted.iter().find(|range| range.id == id)
    }

    /// The range a call names by id, where 0, protobuf's default, is the first.
    pub(crate) fn select(&self, id: u64) -> Result<&Range, ConnectError> {
        if id == 0 {
            return Ok(self.first());
        }
        self.get(RangeId(id))
            .ok_or_else(|| ConnectError::not_found(format!("this node hosts no range {id}")))
    }

    pub(crate) fn for_key(&self, key: &[u8]) -> &Range {
        let holder = self.hosted.iter().rposition(|range| range.span.start.as_slice() <= key);
        // The first range starts at the empty key, which every key follows.
        &self.hosted[holder.unwrap_or(0)]
    }

    /// The one range holding every key of `range`, or a typed refusal naming the ranges it spans.
    pub(crate) fn for_span(&self, range: &KeyRange) -> Result<&Range, ConnectError> {
        let start: &[u8] = match &range.0 {
            Bound::Included(key) | Bound::Excluded(key) => key,
            Bound::Unbounded => &[],
        };
        let holder = self.for_key(start);
        if holder.span.covers(range) {
            return Ok(holder);
        }
        Err(cross_range(self.fragments(range).map(|(range, _)| range.id)))
    }

    /// Clip the request to each owning range, in key order.
    pub(crate) fn fragments(&self, range: &KeyRange) -> impl Iterator<Item = (&Range, KeySpan)> {
        let requested = KeySpan::of(range);
        self.hosted
            .iter()
            .filter_map(move |range| range.span.clip(&requested).map(|part| (range, part)))
    }

    pub(crate) async fn call(
        &self,
        range: &Range,
        request: RangeCall,
    ) -> Result<RangeAnswer, ConnectError> {
        let leader = range.runtime.status().borrow().leader;
        match leader {
            Some(leader) if leader == range.runtime.member().node() => range.call(request).await,
            Some(leader) => self.transport.range_call(leader, range.id, request).await,
            None => Err(range.runtime.not_leader(None)),
        }
    }

    pub(crate) async fn close_snapshot(
        &self,
        range: &Range,
        revision: basisdb_mvcc::Version,
    ) -> Result<(), ConnectError> {
        timeout(Duration::from_secs(5), async {
            while range.runtime.closed() < revision {
                match self.call(range, RangeCall::Close(revision)).await {
                    Ok(RangeAnswer::Closed) => return range.runtime.wait_closed(revision).await,
                    Ok(_) => {
                        return Err(ConnectError::internal("unexpected snapshot close result"));
                    }
                    Err(error)
                        if error.code == ErrorCode::Unavailable
                            || error
                                .details
                                .iter()
                                .any(|detail| detail.type_url == "basisdb.kv.v1.NotLeader") =>
                    {
                        sleep(Duration::from_millis(20)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| ConnectError::unavailable("could not close the snapshot"))?
    }

    /// The one range holding every key in `keys`; the first range when there are none.
    pub(crate) fn for_keys<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a KeyRange>,
    ) -> Result<&Range, ConnectError> {
        let mut held: Option<&Range> = None;
        for keys in keys {
            let range = self.for_span(keys)?;
            match held {
                Some(holder) if holder.id != range.id => {
                    return Err(cross_range([holder.id, range.id].into_iter()));
                }
                _ => held = Some(range),
            }
        }
        Ok(held.unwrap_or_else(|| self.first()))
    }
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
        let ranges = Arc::new(Self::open(config).await?);
        let first = ranges.first();
        let (runtime, state) = (first.runtime.clone(), first.state.clone());
        Ok((ranges, runtime, state))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clipping_partitions_inclusive_and_unbounded_requests() -> Result<(), RangeError> {
        let owned = spans(&[b"m".to_vec(), b"z".to_vec()])?;
        let inclusive =
            KeySpan::of(&(Bound::Excluded(b"a".to_vec()), Bound::Included(b"m".to_vec())));
        let unbounded = KeySpan::of(&(Bound::Included(b"z".to_vec()), Bound::Unbounded));
        let clipped = |request: &KeySpan| {
            owned
                .iter()
                .filter_map(|(id, span)| span.clip(request).map(|part| (*id, part)))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            clipped(&inclusive),
            [
                (RangeId(1), KeySpan { start: b"a\0".to_vec(), end: Some(b"m".to_vec()) }),
                (RangeId(2), KeySpan::point(b"m")),
            ]
        );
        assert_eq!(
            clipped(&unbounded),
            [(RangeId(3), KeySpan { start: b"z".to_vec(), end: None })]
        );
        Ok(())
    }
}
