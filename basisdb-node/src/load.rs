//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Advisory load observations for one range and Raft term.

use std::future::{Future, poll_fn};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::pin::pin;
use std::time::Duration;

use basisdb_mvcc::KeyRange;
use dedalus_raft::Term;
use rustix::time::{ClockId, clock_gettime};
use tokio::time::Instant;

use crate::range::Span;
use crate::versioned::MAX_STORE_KEY_BYTES;

const WINDOW_SECONDS: f64 = 10.0;
const SAMPLE_SIZE: usize = 20;
const SAMPLE_AGE: Duration = Duration::from_secs(30);
const SPLIT_DELAY: Duration = Duration::from_secs(10);
const MIN_SIDE_SAMPLES: usize = SAMPLE_SIZE / 5;

/// Per-range load limits for evaluating an automatic split.
#[derive(Debug, Clone, Copy, Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadThresholds {
    /// Requests served per second.
    pub requests_per_second: Option<f64>,
    /// Seconds of work on a CPU per second.
    pub cpu_seconds_per_second: Option<f64>,
}

impl LoadThresholds {
    /// Whether every configured limit is finite and positive.
    pub fn is_valid(self) -> bool {
        [self.requests_per_second, self.cpu_seconds_per_second]
            .into_iter()
            .flatten()
            .all(|limit| limit.is_finite() && limit > 0.0)
    }

    fn exceeded(self, requests: f64, cpu_seconds: f64, window: f64) -> bool {
        self.requests_per_second.is_some_and(|limit| requests > limit * window)
            || self.cpu_seconds_per_second.is_some_and(|limit| cpu_seconds > limit * window)
    }

    /// Whether neither limit is configured.
    pub fn is_empty(&self) -> bool {
        self.requests_per_second.is_none() && self.cpu_seconds_per_second.is_none()
    }
}

#[derive(Clone, Default)]
pub(crate) struct LoadReport {
    pub(crate) requests_per_second: f64,
    pub(crate) cpu_seconds_per_second: f64,
    pub(crate) samples: usize,
    pub(crate) hot_key: bool,
    pub(crate) split_candidate: Option<Vec<u8>>,
    pub(crate) sustained_overload: bool,
}

#[derive(Clone, Default)]
pub(crate) enum Footprint {
    #[default]
    Unknown,
    Keys(KeyRange),
}

impl Footprint {
    pub(crate) fn point(key: Vec<u8>) -> Self {
        if key.len() > MAX_STORE_KEY_BYTES {
            return Self::Unknown;
        }
        Self::Keys((Included(key.clone()), Included(key)))
    }

    pub(crate) fn span(keys: &KeyRange) -> Self {
        Self::from_bounds(&keys.0, &keys.1)
    }

    fn from_bounds(start: &Bound<Vec<u8>>, end: &Bound<Vec<u8>>) -> Self {
        let bounded = |bound: &Bound<Vec<u8>>| match bound {
            Included(key) | Excluded(key) => key.len() <= MAX_STORE_KEY_BYTES,
            Unbounded => true,
        };
        if bounded(start) && bounded(end) {
            Self::Keys((start.clone(), end.clone()))
        } else {
            Self::Unknown
        }
    }

    pub(crate) fn covering(keys: &[KeyRange]) -> Self {
        let start =
            keys.iter().map(|(start, _)| start).min_by(|a, b| start_order(a).cmp(&start_order(b)));
        let end = keys.iter().map(|(_, end)| end).max_by(|a, b| end_order(a).cmp(&end_order(b)));
        match (start, end) {
            (Some(start), Some(end)) => Self::from_bounds(start, end),
            _ => Self::Unknown,
        }
    }
}

fn start_order(key: &Bound<Vec<u8>>) -> Option<(&[u8], bool)> {
    match key {
        Unbounded => None,
        Included(key) => Some((key, false)),
        Excluded(key) => Some((key, true)),
    }
}

fn end_order(key: &Bound<Vec<u8>>) -> (bool, Option<(&[u8], bool)>) {
    match key {
        Unbounded => (true, None),
        Included(key) => (false, Some((key, true))),
        Excluded(key) => (false, Some((key, false))),
    }
}

struct Sample {
    at: Instant,
    priority: f64,
    footprint: Footprint,
}

pub(crate) struct Load {
    term: Term,
    started: Instant,
    last: Instant,
    requests: f64,
    cpu_seconds: f64,
    limits: LoadThresholds,
    overloaded_since: Option<Instant>,
    samples: Vec<Sample>,
    random: u64,
}

impl Load {
    pub(crate) fn new(now: Instant, random: u64, limits: LoadThresholds) -> Self {
        Self {
            term: 0,
            started: now,
            last: now,
            requests: 0.0,
            cpu_seconds: 0.0,
            limits,
            overloaded_since: None,
            samples: Vec::with_capacity(SAMPLE_SIZE),
            random: random.max(1),
        }
    }

    pub(crate) fn record(&mut self, term: Term, now: Instant, cpu: f64, footprint: Footprint) {
        if self.term != term {
            self.term = term;
            self.started = now;
            self.last = now;
            self.requests = 0.0;
            self.cpu_seconds = 0.0;
            self.overloaded_since = None;
            self.samples.clear();
        }

        let window = effective_window(self.started, now);
        let decay = decay(self.last, now);
        self.requests *= decay;
        self.cpu_seconds *= decay;
        // Both rates only decrease between arrivals, so the current value
        // tells whether the threshold was crossed during the idle gap.
        if !self.limits.exceeded(self.requests, self.cpu_seconds, window) {
            self.overloaded_since = None;
        }
        self.requests += 1.0;
        self.cpu_seconds += cpu;
        if self.limits.exceeded(self.requests, self.cpu_seconds, window) {
            self.overloaded_since.get_or_insert(now);
        }
        self.last = now;
        self.samples.retain(|sample| now.duration_since(sample.at) < SAMPLE_AGE);

        // Exponential priority sampling favors recent requests while keeping repeats.
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        let bits = u32::try_from(self.random >> 32).unwrap_or(u32::MAX);
        let uniform = (f64::from(bits) + 0.5) / (f64::from(u32::MAX) + 1.0);
        let priority =
            (-uniform.ln()).ln() - now.duration_since(self.started).as_secs_f64() / WINDOW_SECONDS;
        let sample = Sample { at: now, priority, footprint };
        if self.samples.len() < SAMPLE_SIZE {
            self.samples.push(sample);
        } else if let Some(worst) =
            self.samples.iter_mut().max_by(|a, b| a.priority.total_cmp(&b.priority))
            && priority < worst.priority
        {
            *worst = sample;
        }
    }

    pub(crate) fn report(&self, term: Term, now: Instant, span: &Span) -> LoadReport {
        if term != self.term {
            return LoadReport::default();
        }
        let window = effective_window(self.started, now);
        let factor = decay(self.last, now) / window;
        let samples: Vec<_> = self
            .samples
            .iter()
            .filter(|sample| now.duration_since(sample.at) < SAMPLE_AGE)
            .map(|sample| &sample.footprint)
            .collect();
        let mut report = LoadReport {
            requests_per_second: self.requests * factor,
            cpu_seconds_per_second: self.cpu_seconds * factor,
            samples: samples.len(),
            sustained_overload: self
                .overloaded_since
                .is_some_and(|since| now.duration_since(since) >= SPLIT_DELAY)
                && self.limits.exceeded(
                    self.requests * factor * window,
                    self.cpu_seconds * factor * window,
                    window,
                ),
            ..LoadReport::default()
        };
        if samples.len() == SAMPLE_SIZE {
            report.hot_key = dominant_key(&samples);
            if !report.hot_key {
                report.split_candidate = split_candidate(&samples, span).map(<[u8]>::to_vec);
            }
        }
        report
    }
}

fn decay(since: Instant, now: Instant) -> f64 {
    (-now.duration_since(since).as_secs_f64() / WINDOW_SECONDS).exp()
}

fn effective_window(since: Instant, now: Instant) -> f64 {
    // A new owner has less history than a full decay window. Divide by
    // the collected decay mass, with a floor to damp the first few samples.
    WINDOW_SECONDS * (1.0 - decay(since, now)).max(0.2)
}

fn point(footprint: &Footprint) -> Option<&[u8]> {
    match footprint {
        Footprint::Keys((Included(start), Included(end))) if start == end => Some(start),
        _ => None,
    }
}

fn dominant_key(samples: &[&Footprint]) -> bool {
    samples.iter().filter_map(|sample| point(sample)).any(|key| {
        let same = samples.iter().filter(|sample| point(sample) == Some(key)).count();
        same > samples.len() - (samples.len() * MIN_SIDE_SAMPLES).div_ceil(SAMPLE_SIZE)
    })
}

fn split_candidate<'a>(samples: &[&'a Footprint], span: &Span) -> Option<&'a [u8]> {
    samples
        .iter()
        .filter_map(|sample| point(sample))
        .filter(|key| {
            *key > span.start.as_slice() && span.end.as_deref().is_none_or(|end| *key < end)
        })
        .filter_map(|key| {
            let mut left = 0;
            let mut right = 0;
            for sample in samples {
                match sample {
                    Footprint::Keys((_, Included(end))) if end.as_slice() < key => left += 1,
                    Footprint::Keys((_, Excluded(end))) if end.as_slice() <= key => left += 1,
                    Footprint::Keys((Included(start) | Excluded(start), _))
                        if start.as_slice() >= key =>
                    {
                        right += 1;
                    }
                    _ => {}
                }
            }
            // Charge crossing and unknown requests to both children.
            let crossing = samples.len() - left - right;
            // Require at least one fifth of the sample to stay on each side.
            let minimum = (samples.len() * MIN_SIDE_SAMPLES).div_ceil(SAMPLE_SIZE);
            (left >= minimum && right >= minimum).then_some((
                left.max(right) + crossing,
                crossing,
                key,
            ))
        })
        .min()
        .map(|(_, _, key)| key)
}

/// Measure CPU on the actual polling thread, excluding time the future is parked.
pub(crate) async fn measure<T>(future: impl Future<Output = T>, mut cpu: Option<&mut f64>) -> T {
    let mut future = pin!(future);
    poll_fn(|context| {
        let Some(cpu) = cpu.as_deref_mut() else {
            return future.as_mut().poll(context);
        };
        let before = clock_gettime(ClockId::ThreadCPUTime);
        let result = future.as_mut().poll(context);
        if let Some(used) = clock_gettime(ClockId::ThreadCPUTime).checked_sub(before) {
            *cpu += Duration::try_from(used).unwrap_or_default().as_secs_f64();
        }
        result
    })
    .await
}

#[cfg(test)]
mod tests {
    use hegel::{TestCase, generators as gs};

    use super::*;

    fn span() -> Span {
        Span { start: b"a".into(), end: Some(b"z".into()) }
    }

    #[test]
    fn load_decays_across_idle_time_and_resets_on_a_new_term() {
        let now = Instant::now();
        let mut load = Load::new(now, 1, LoadThresholds::default());
        for _ in 0..20 {
            load.record(3, now, 0.05, Footprint::point(b"key".into()));
        }
        let full = load.report(3, now, &span());
        assert_eq!(full.samples, 20);
        assert!((full.requests_per_second - 10.0).abs() < 1e-10);
        assert!((full.cpu_seconds_per_second - 0.5).abs() < 1e-10);
        assert!(full.hot_key);
        assert!(full.split_candidate.is_none());

        let later = now + Duration::from_secs(10);
        let idle = load.report(3, later, &span());
        let expected = 2.0 / (std::f64::consts::E - 1.0);
        assert!((idle.requests_per_second - expected).abs() < 1e-10);
        assert_eq!(load.report(4, later, &span()).samples, 0);
        load.record(4, later, 0.05, Footprint::point(b"key".into()));
        assert_eq!(load.report(4, later, &span()).samples, 1);
    }

    #[test]
    fn steady_demand_is_visible_in_a_fresh_epoch() {
        let start = Instant::now();
        let limits = LoadThresholds::default();
        let mut load = Load::new(start, 1, limits);
        for step in 0..=400 {
            let now = start + Duration::from_millis(step * 10);
            load.record(1, now, 0.002, Footprint::Unknown);
        }
        let report = load.report(1, start + Duration::from_secs(4), &span());
        assert!((report.requests_per_second - 100.0).abs() < 1.0);
        assert!((report.cpu_seconds_per_second - 0.2).abs() < 0.002);
    }

    #[test]
    fn a_hot_key_leaves_too_little_load_for_a_second_child() {
        let hot = Footprint::point(b"b".to_vec());
        let cold = Footprint::point(b"m".to_vec());
        let mut samples = [&hot; SAMPLE_SIZE];
        samples[16..].fill(&cold);
        assert!(!dominant_key(&samples));
        assert_eq!(split_candidate(&samples, &span()), Some(b"m".as_slice()));
        samples[16] = &hot;
        assert!(dominant_key(&samples));
        assert!(split_candidate(&samples, &span()).is_none());
    }

    #[test]
    fn recent_bounded_reservoir_drops_old_hotspot_evidence() {
        let now = Instant::now();
        let mut load = Load::new(now, 1, LoadThresholds::default());
        for _ in 0..100 {
            load.record(1, now, 0.0, Footprint::point(b"old".into()));
        }
        assert_eq!(load.report(1, now, &span()).samples, SAMPLE_SIZE);

        let later = now + SAMPLE_AGE;
        assert_eq!(load.report(1, later, &span()).samples, 0);
        for _ in 0..10 {
            for key in [b"key", b"low"] {
                load.record(1, later, 0.0, Footprint::point(key.to_vec()));
            }
        }
        let report = load.report(1, later, &span());
        assert!(!report.hot_key);
        assert_eq!(report.split_candidate, Some(b"low".to_vec()));
    }

    #[test]
    fn overload_requires_ten_continuous_seconds_in_one_term() {
        let start = Instant::now();
        let limits = LoadThresholds { requests_per_second: Some(1.0), ..LoadThresholds::default() };
        let mut load = Load::new(start, 1, limits);
        let burst = |load: &mut Load, term, at| {
            for _ in 0..30 {
                load.record(term, at, 0.0, Footprint::Unknown);
            }
        };
        burst(&mut load, 1, start);
        let before_gate = (start + SPLIT_DELAY).checked_sub(Duration::from_millis(1)).unwrap();
        assert!(!load.report(1, before_gate, &span()).sustained_overload);
        assert!(load.report(1, start + SPLIT_DELAY, &span()).sustained_overload);
        let after_gap = start + Duration::from_secs(30);
        burst(&mut load, 1, after_gap);
        assert!(!load.report(1, after_gap, &span()).sustained_overload);
        let new_term = after_gap + SPLIT_DELAY;
        burst(&mut load, 2, new_term);
        assert!(!load.report(2, new_term, &span()).sustained_overload);
    }

    #[hegel::test]
    fn load_split_is_a_complete_sampled_key(tc: TestCase) {
        let start = tc.draw(gs::integers::<u8>().max_value(254));
        let end = tc.draw(gs::integers::<u8>().min_value(start + 1));
        let span = Span { start: vec![start, 0], end: Some(vec![end, 0]) };
        let footprints: Vec<_> = (0..SAMPLE_SIZE)
            .map(|_| {
                let byte = tc.draw(gs::integers::<u8>().min_value(start).max_value(end));
                Footprint::point(vec![byte, 0, 255])
            })
            .collect();
        let samples: Vec<_> = footprints.iter().collect();
        if let Some(boundary) = split_candidate(&samples, &span) {
            assert!(span.start.as_slice() < boundary);
            assert!(boundary < span.end.as_deref().unwrap());
            assert!(samples.iter().any(|sample| point(sample) == Some(boundary)));
            let left = samples.iter().filter(|sample| point(sample).unwrap() < boundary).count();
            assert!((MIN_SIDE_SAMPLES..=SAMPLE_SIZE - MIN_SIDE_SAMPLES).contains(&left));
        }
    }

    #[test]
    fn split_scores_spans_and_respects_half_open_bounds() {
        let footprints = [
            Footprint::point(b"a".into()),
            Footprint::point(b"b".into()),
            Footprint::point(b"m".into()),
            Footprint::point(b"y".into()),
            Footprint::span(&(Included(b"a".into()), Excluded(b"m".into()))),
            Footprint::span(&(Included(b"b".into()), Included(b"m".into()))),
            Footprint::Unknown,
        ];
        let samples: Vec<_> = footprints.iter().collect();
        // A point at the cut goes right, while a scan ending just before it goes left.
        assert_eq!(split_candidate(&samples, &span()), Some(b"m".as_slice()));
        let scans = [&footprints[4], &footprints[5]];
        assert_eq!(split_candidate(&scans, &span()), None);
        let narrowed = Span { start: b"b".into(), end: Some(b"m".into()) };
        assert_eq!(split_candidate(&samples, &narrowed), None);
    }
}
