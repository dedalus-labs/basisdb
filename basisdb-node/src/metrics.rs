//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! What a supervisor asks a node: `/readyz` says whether it serves, and
//! `/metrics` reports each range's progress in Prometheus text format.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use axum::extract::State;
use axum::http::StatusCode;
use dedalus_raft::LogIndex;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;

use crate::load::LoadReport;
use crate::range::RangeId;
use crate::service::KvApi;

/// Proposal latency buckets, from half a millisecond to about 16 seconds.
const PROPOSAL_BUCKET_START: f64 = 0.0005;
const PROPOSAL_BUCKET_FACTOR: f64 = 2.0;
const PROPOSAL_BUCKETS: u16 = 16;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RangeLabel {
    range: u64,
}

/// One range's Raft progress on this node, read under its machine lock.
pub(crate) struct Progress {
    /// The configured node id of the range's leader, if one is known.
    pub(crate) leader_slot: Option<u64>,
    pub(crate) is_leader: bool,
    pub(crate) commit: LogIndex,
    pub(crate) applied: LogIndex,
}

/// Every metric the node reports, one series per range.
pub(crate) struct Metrics {
    registry: Registry,
    applied: Family<RangeLabel, Gauge>,
    committed: Family<RangeLabel, Gauge>,
    leader: Family<RangeLabel, Gauge>,
    is_leader: Family<RangeLabel, Gauge>,
    proposals: Family<RangeLabel, Histogram, fn() -> Histogram>,
    load_requests: Family<RangeLabel, Gauge<f64, AtomicU64>>,
    load_cpu: Family<RangeLabel, Gauge<f64, AtomicU64>>,
    load_samples: Family<RangeLabel, Gauge>,
    load_hot_key: Family<RangeLabel, Gauge>,
    load_split_candidate: Family<RangeLabel, Gauge>,
    load_split_ready: Family<RangeLabel, Gauge>,
    balanced_leader_transfers: Counter,
}

fn proposal_histogram() -> Histogram {
    Histogram::new(exponential_buckets(
        PROPOSAL_BUCKET_START,
        PROPOSAL_BUCKET_FACTOR,
        PROPOSAL_BUCKETS,
    ))
}

impl Metrics {
    pub(crate) fn new() -> Self {
        let mut registry = Registry::with_prefix("basisdb");
        let applied = Family::default();
        let committed = Family::default();
        let leader = Family::default();
        let is_leader = Family::default();
        let proposals = Family::new_with_constructor(proposal_histogram as fn() -> Histogram);
        let load_requests = Family::default();
        let load_cpu = Family::default();
        let load_samples = Family::default();
        let load_hot_key = Family::default();
        let load_split_candidate = Family::default();
        let load_split_ready = Family::default();
        let balanced_leader_transfers = Counter::default();
        registry.register("range_applied_index", "Last log index applied", applied.clone());
        registry.register(
            "range_commit_index",
            "Last log index known committed",
            committed.clone(),
        );
        registry.register(
            "range_leader_slot",
            "Node id of the leader, or 0 if none is known",
            leader.clone(),
        );
        registry.register(
            "range_is_leader",
            "1 while this node leads the range",
            is_leader.clone(),
        );
        registry.register(
            "range_proposal_duration_seconds",
            "Time from proposing a command to its result",
            proposals.clone(),
        );
        registry.register(
            "range_load_requests_per_second",
            "Decaying rate of observed leader requests",
            load_requests.clone(),
        );
        registry.register(
            "range_load_cpu_seconds_per_second",
            "Decaying rate of CPU time attributed to observed leader requests",
            load_cpu.clone(),
        );
        registry.register(
            "range_load_samples",
            "Recent requests in the leader's load reservoir",
            load_samples.clone(),
        );
        registry.register(
            "range_load_hot_key",
            "1 when one point key dominates a full load sample",
            load_hot_key.clone(),
        );
        registry.register(
            "range_load_split_candidate",
            "1 when a full load sample has a whole-key cut with work on both sides",
            load_split_candidate.clone(),
        );
        registry.register(
            "range_load_split_ready",
            "1 when a split candidate follows ten seconds of sustained overload",
            load_split_ready.clone(),
        );
        registry.register(
            "balanced_leader_transfers",
            "Leadership transfers confirmed by the load balancer",
            balanced_leader_transfers.clone(),
        );
        Self {
            registry,
            applied,
            committed,
            leader,
            is_leader,
            proposals,
            load_requests,
            load_cpu,
            load_samples,
            load_hot_key,
            load_split_candidate,
            load_split_ready,
            balanced_leader_transfers,
        }
    }

    pub(crate) fn balanced_leader_transfer(&self) {
        self.balanced_leader_transfers.inc();
    }

    /// The latency histogram of `range`'s proposals.
    pub(crate) fn proposals(&self, range: RangeId) -> Histogram {
        self.proposals.get_or_create(&RangeLabel { range: range.0 }).clone()
    }

    fn record(&self, range: RangeId, progress: &Progress) {
        let label = RangeLabel { range: range.0 };
        self.applied.get_or_create(&label).set(gauge(progress.applied));
        self.committed.get_or_create(&label).set(gauge(progress.commit));
        self.leader.get_or_create(&label).set(gauge(progress.leader_slot.unwrap_or(0)));
        self.is_leader.get_or_create(&label).set(i64::from(progress.is_leader));
    }

    fn record_load(&self, range: RangeId, report: &LoadReport) {
        let label = RangeLabel { range: range.0 };
        self.load_requests.get_or_create(&label).set(report.requests_per_second);
        self.load_cpu.get_or_create(&label).set(report.cpu_seconds_per_second);
        self.load_samples
            .get_or_create(&label)
            .set(i64::try_from(report.samples).unwrap_or(i64::MAX));
        self.load_hot_key.get_or_create(&label).set(i64::from(report.hot_key));
        let candidate = report.split_candidate.is_some();
        self.load_split_candidate.get_or_create(&label).set(i64::from(candidate));
        self.load_split_ready
            .get_or_create(&label)
            .set(i64::from(candidate && report.sustained_overload));
    }
}

/// Gauges are signed, so an index past `i64::MAX` reads as the maximum.
fn gauge(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// `GET /metrics`: every range's progress, read at scrape time.
pub(crate) async fn metrics(State(api): State<Arc<KvApi>>) -> Result<String, StatusCode> {
    let metrics = api.ranges.metrics();
    for range in api.ranges.iter() {
        metrics.record(range.id, &range.runtime.progress());
        if let Some(report) = range.runtime.load_report(&range.span) {
            metrics.record_load(range.id, &report);
        }
    }
    let mut text = String::new();
    encode(&mut text, &metrics.registry).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(text)
}

/// `GET /readyz`: ready once every range knows its leader and this node has
/// applied everything it knows committed. Otherwise 503, naming each range
/// that is not.
pub(crate) async fn readyz(State(api): State<Arc<KvApi>>) -> (StatusCode, String) {
    let mut waiting = String::new();
    for range in api.ranges.iter() {
        let progress = range.runtime.progress();
        if progress.leader_slot.is_none() {
            let _ = writeln!(waiting, "range {}: no leader is known", range.id);
        } else if progress.applied < progress.commit {
            let _ = writeln!(
                waiting,
                "range {}: applied {} of {} committed",
                range.id, progress.applied, progress.commit
            );
        }
    }
    if waiting.is_empty() {
        (StatusCode::OK, "ready\n".to_owned())
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, waiting)
    }
}
