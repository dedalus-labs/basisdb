//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Assigning revisions and waiting for bounded time.

use fs_err::{File, OpenOptions};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use basisdb_mvcc::Version;
use connectrpc::ConnectError;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::time::Instant;

use crate::NodeConfig;

const LOGICAL_BITS: u32 = 11;
const LOGICAL_MASK: u64 = (1 << LOGICAL_BITS) - 1;
pub(crate) const MAX_REVISION: Version = (1 << 63) - 1;
const MAX_TIME: u64 = MAX_REVISION >> LOGICAL_BITS;
const COMMIT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_FUTURE_SKEW_US: u64 = 1_000_000;
const ADMISSION_LEAD_US: u64 = 20_000;
pub(crate) const MAX_ADMISSION_LEAD: Version = MAX_FUTURE_SKEW_US << LOGICAL_BITS;
const MINUTE_US: u64 = 60_000_000;
const RETENTION_US: u64 = 60 * MINUTE_US;

pub(crate) fn millis(revision: Version) -> u64 {
    (revision >> LOGICAL_BITS) / 1_000
}

/// The zero slot at each microsecond is available to coordinators only.
pub(crate) fn attempt_slot(revision: Version) -> bool {
    revision & LOGICAL_MASK == 0
}

pub(crate) fn retention_boundary(before: Version, after: Version) -> Option<Version> {
    let (before, after) = (before >> LOGICAL_BITS, after >> LOGICAL_BITS);
    (before / MINUTE_US != after / MINUTE_US)
        .then(|| after.saturating_sub(RETENTION_US) << LOGICAL_BITS)
}

/// The source of commit timestamps. Only a stable standalone node can
/// start without configuring an interval provider.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "kebab-case", deny_unknown_fields)]
pub enum TimeConfig {
    /// Exercise pre-timestamp log replay in unit tests only.
    #[cfg(test)]
    #[serde(skip)]
    LogIndex,
    /// Process-wide monotonic time for one stable replica.
    #[default]
    Local,
    /// Same-host development replicas sharing one kernel clock.
    Loopback,
    /// A clock daemon publishes time bounds through `ClockBound` shared memory.
    SharedMemory {
        /// Widest acceptable interval, in microseconds.
        max_uncertainty_us: u64,
    },
    /// Time bounds derived from chronyd's tracking data.
    Ntp {
        /// Address of the chronyd command socket.
        address: SocketAddr,
        /// Widest acceptable interval, in microseconds.
        max_uncertainty_us: u64,
    },
    /// A bounded clock for loopback replicas on one test host.
    #[cfg(any(test, feature = "test-bounded-time"))]
    TestBounded,
    /// Test a fast or slow clock without changing the host clock.
    #[cfg(any(test, feature = "test-bounded-time"))]
    TestSkew {
        /// Signed offset in microseconds, limited to 100 ms.
        offset_us: i32,
    },
}

impl TimeConfig {
    /// Whether this configuration continues to assign log-index revisions.
    pub fn is_legacy(&self) -> bool {
        #[cfg(test)]
        {
            *self == Self::LogIndex
        }
        #[cfg(not(test))]
        {
            false
        }
    }
}

/// A failure to establish or use commit time. Startup errors from [`crate::launch`]
/// can be downcast to this type.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ClockError {
    /// A same-host clock was requested for a remote peer or listener.
    #[error("loopback time requires loopback listeners and peer addresses")]
    NonLoopback,
    /// Local time cannot safely coordinate distributed replicas.
    #[error(
        "local time requires one stable standalone replica; configure a bounded [time] provider for a cluster"
    )]
    LocalNeedsStandalone,
    /// The standalone clock needs exclusive access to persistent state.
    #[error("local time could not exclusively lock the data directory")]
    DataLock(#[source] std::io::Error),
    /// The named provider could not guarantee a bound.
    #[error("the {provider} clock is unavailable: {source}")]
    Provider {
        /// Configured provider name.
        provider: &'static str,
        /// Reason the reading failed.
        source: basistime::TimeError,
    },
    /// The named provider returned unusable bounds.
    #[error("the {provider} clock returned an invalid or out-of-range interval")]
    InvalidInterval {
        /// Configured provider name.
        provider: &'static str,
    },
    /// A local timestamp cannot be represented.
    #[error("the clock returned an invalid or out-of-range timestamp interval")]
    Bounds,
    /// No revision remains above the last committed revision.
    #[error("the timestamp space is exhausted")]
    Exhausted,
    /// Commit time did not pass within the wait deadline.
    #[error("the timestamp did not pass the clock's earliest bound before the deadline")]
    Wait,
    /// The proposed revision is too far ahead of the clock.
    #[error("the requested revision is beyond the clock's future skew limit")]
    Future,
}

impl ClockError {
    pub(crate) fn connect_error(&self) -> ConnectError {
        ConnectError::unavailable(self.to_string())
    }
}

pub(crate) enum Clock {
    Local { floor: AtomicU64, _lock: File },
    Bounded { name: &'static str, source: Box<dyn basistime::TimeProvider> },
}

impl Clock {
    pub(crate) fn open(config: &NodeConfig) -> Result<Option<Self>, ClockError> {
        let provider = match config.time {
            #[cfg(test)]
            TimeConfig::LogIndex => return Ok(None),
            TimeConfig::Loopback => {
                if !config.listen.is_loopback()
                    || config
                        .peers
                        .values()
                        .chain(config.client_peers.values())
                        .any(|a| !a.ip().is_loopback())
                {
                    return Err(ClockError::NonLoopback);
                }
                basistime::Provider::Assumed(basistime::AssumedConfig {
                    max_offset: Duration::from_millis(1),
                })
            }
            #[cfg(any(test, feature = "test-bounded-time"))]
            TimeConfig::TestSkew { offset_us } => {
                let source = Skewed::new(offset_us)?;
                return Self::bounded("test-skew", Box::new(source)).map(Some);
            }
            TimeConfig::Local => {
                if config.join
                    || config.peers.len() != 1
                    || !matches!(config.durability, crate::Durability::Stable)
                {
                    return Err(ClockError::LocalNeedsStandalone);
                }
                let data = std::path::Path::new(config.storage.data_dir.as_str());
                fs_err::create_dir_all(data).map_err(ClockError::DataLock)?;
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(data.join("local-time.lock"))
                    .map_err(ClockError::DataLock)?;
                file.try_lock().map_err(|error| ClockError::DataLock(error.into()))?;
                return Ok(Some(Self::Local { floor: AtomicU64::new(0), _lock: file }));
            }
            TimeConfig::SharedMemory { max_uncertainty_us } => {
                basistime::Provider::SharedMemory(basistime::SharedMemoryConfig {
                    max_uncertainty: Duration::from_micros(max_uncertainty_us),
                })
            }
            TimeConfig::Ntp { address, max_uncertainty_us } => {
                basistime::Provider::Ntp(basistime::NtpConfig {
                    address,
                    max_uncertainty: Duration::from_micros(max_uncertainty_us),
                })
            }
            #[cfg(any(test, feature = "test-bounded-time"))]
            TimeConfig::TestBounded => basistime::Provider::Assumed(basistime::AssumedConfig {
                max_offset: Duration::from_millis(1),
            }),
        };
        let name = provider.key();
        let source =
            provider.open().map_err(|source| ClockError::Provider { provider: name, source })?;
        Self::bounded(name, source).map(Some)
    }

    fn bounded(
        name: &'static str,
        source: Box<dyn basistime::TimeProvider>,
    ) -> Result<Self, ClockError> {
        let clock = Self::Bounded { name, source };
        clock.bounds()?;
        Ok(clock)
    }

    pub(crate) fn is_local(&self) -> bool {
        matches!(self, Self::Local { .. })
    }

    pub(crate) fn observe(&self, revision: Version) {
        if let Self::Local { floor, .. } = self {
            floor.fetch_max(revision, Ordering::AcqRel);
        }
    }

    pub(crate) fn proposal(
        &self,
        last: Version,
        minimum: Version,
        reserved: impl Fn(Version) -> bool,
    ) -> Result<Version, ClockError> {
        let (_, latest) = self.bounds()?;
        let first = successor(last)?.max(pack(latest)?).max(minimum);
        if let Self::Local { floor, .. } = self {
            let mut previous = floor.load(Ordering::Acquire);
            loop {
                let candidate = available(first.max(successor(previous)?), &reserved)?;
                match floor.compare_exchange_weak(
                    previous,
                    candidate,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return Ok(candidate),
                    Err(observed) => previous = observed,
                }
            }
        }
        available(first, reserved)
    }

    pub(crate) fn snapshot(&self) -> Result<Version, ClockError> {
        let (_, latest) = self.bounds()?;
        let revision = pack(latest)?;
        Ok(match self {
            Self::Local { floor, .. } => floor.fetch_max(revision, Ordering::AcqRel).max(revision),
            Self::Bounded { .. } => revision,
        })
    }

    pub(crate) fn attempt(&self, minimum: Version) -> Result<Version, ClockError> {
        let (_, latest) = self.bounds()?;
        let lead = pack(latest.saturating_add(ADMISSION_LEAD_US))?;
        let limit = pack(latest.saturating_add(MAX_FUTURE_SKEW_US))?;
        let mut candidate = lead.max(minimum);
        if let Self::Local { floor, .. } = self {
            candidate = candidate.max(successor(floor.load(Ordering::Acquire))?);
        }
        candidate = candidate.saturating_add(LOGICAL_MASK) & !LOGICAL_MASK;
        if candidate > limit {
            return Err(ClockError::Future);
        }
        Ok(candidate)
    }

    pub(crate) fn recovery_due(&self, revision: Version) -> bool {
        self.bounds().is_ok_and(|(earliest, _)| earliest > (revision >> LOGICAL_BITS) + 100_000)
    }

    pub(crate) fn check_close(&self, revision: Version) -> Result<(), ClockError> {
        let (_, latest) = self.bounds()?;
        let limit = pack(latest.saturating_add(MAX_FUTURE_SKEW_US).min(MAX_TIME))?;
        let limit = match self {
            Self::Local { floor, .. } => limit.max(floor.load(Ordering::Acquire)),
            Self::Bounded { .. } => limit,
        };
        if revision > limit {
            return Err(ClockError::Future);
        }
        Ok(())
    }

    pub(crate) async fn acknowledge(&self, revision: Version) -> Result<(), ClockError> {
        let Self::Bounded { .. } = self else {
            self.observe(revision);
            return Ok(());
        };
        let deadline = Instant::now() + COMMIT_WAIT_TIMEOUT;
        let target = revision >> LOGICAL_BITS;
        loop {
            let (earliest, _) = self.bounds()?;
            if earliest > target {
                return Ok(());
            }
            let delay = Duration::from_micros((target - earliest + 1).min(1_000));
            if Instant::now() >= deadline {
                return Err(ClockError::Wait);
            }
            tokio::time::sleep(delay).await;
        }
    }

    #[expect(clippy::disallowed_types, reason = "local mode reads the system UTC clock")]
    pub(crate) fn bounds(&self) -> Result<(u64, u64), ClockError> {
        match self {
            Self::Local { .. } => {
                let time = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| ClockError::Bounds)?;
                let us = u64::try_from(time.as_micros()).map_err(|_| ClockError::Bounds)?;
                pack(us)?;
                Ok((us, us))
            }
            Self::Bounded { name, source } => {
                let reading = source
                    .now_interval()
                    .map_err(|source| ClockError::Provider { provider: name, source })?;
                let invalid = || ClockError::InvalidInterval { provider: name };
                let earliest = u64::try_from(reading.earliest.0).map_err(|_| invalid())?;
                let latest = u64::try_from(reading.latest.0).map_err(|_| invalid())?;
                if earliest > latest || latest > MAX_TIME {
                    return Err(invalid());
                }
                Ok((earliest, latest))
            }
        }
    }
}

fn pack(micros: u64) -> Result<Version, ClockError> {
    if micros > MAX_TIME {
        return Err(ClockError::Bounds);
    }
    Ok(micros << LOGICAL_BITS)
}

fn successor(revision: Version) -> Result<Version, ClockError> {
    if revision >= MAX_REVISION {
        return Err(ClockError::Exhausted);
    }
    Ok(revision + 1)
}

fn available(
    mut revision: Version,
    reserved: impl Fn(Version) -> bool,
) -> Result<Version, ClockError> {
    if revision > MAX_REVISION {
        return Err(ClockError::Exhausted);
    }
    while reserved(revision) {
        revision = successor(revision)?;
    }
    Ok(revision)
}

/// Offset the reported clock while widening its uncertainty to keep real UTC
/// inside the interval. No host clock or other replica is modified.
#[cfg(any(test, feature = "test-bounded-time"))]
struct Skewed {
    source: basistime::Assumed,
    offset_us: i32,
}

#[cfg(any(test, feature = "test-bounded-time"))]
impl Skewed {
    fn new(offset_us: i32) -> Result<Self, ClockError> {
        let magnitude = offset_us.unsigned_abs();
        if magnitude > 100_000 {
            return Err(ClockError::InvalidInterval { provider: "test-skew" });
        }
        Ok(Self {
            source: basistime::Assumed::new(Duration::from_micros(u64::from(magnitude) + 1_000)),
            offset_us,
        })
    }
}

#[cfg(any(test, feature = "test-bounded-time"))]
impl basistime::TimeProvider for Skewed {
    fn now_interval(&self) -> Result<basistime::ClockReading, basistime::TimeError> {
        let mut reading = self.source.now_interval()?;
        reading.earliest.0 += i128::from(self.offset_us);
        reading.latest.0 += i128::from(self.offset_us);
        Ok(reading)
    }

    fn name(&self) -> &'static str {
        "test-skew"
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use basistime::{ClockReading, TimeError, TimeProvider, Timestamp};
    use hegel::{TestCase, generators as gs};

    use super::*;

    struct Manual {
        earliest: Arc<AtomicU64>,
        latest: u64,
    }

    impl TimeProvider for Manual {
        fn now_interval(&self) -> Result<ClockReading, TimeError> {
            let earliest = self.earliest.load(Ordering::Acquire);
            if earliest == u64::MAX {
                return Err(TimeError::Unsynchronized("test clock stopped"));
            }
            Ok(ClockReading {
                earliest: Timestamp(i128::from(earliest)),
                latest: Timestamp(i128::from(self.latest)),
            })
        }

        fn name(&self) -> &'static str {
            "manual"
        }
    }

    #[hegel::test]
    fn commit_wait_requires_strictly_later_earliest(tc: TestCase) {
        let instant = tc.draw(gs::integers::<u64>().min_value(1).max_value(MAX_TIME - 1));
        let logical = tc.draw(gs::integers::<u64>().max_value(LOGICAL_MASK));
        let revision = pack(instant).unwrap() | logical;
        let earliest = Arc::new(AtomicU64::new(instant - 1));
        let clock = Clock::bounded(
            "manual",
            Box::new(Manual { earliest: earliest.clone(), latest: instant + 1 }),
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        runtime.block_on(async {
            for lower in [instant - 1, instant] {
                earliest.store(lower, Ordering::Release);
                let mut wait = std::pin::pin!(clock.acknowledge(revision));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(wait.as_mut().poll(&mut context).is_pending());
            }
            earliest.store(instant + 1, Ordering::Release);
            clock.acknowledge(revision).await.unwrap();
            earliest.store(u64::MAX, Ordering::Release);
            assert!(matches!(
                clock.acknowledge(revision).await,
                Err(ClockError::Provider { provider: "manual", .. })
            ));
        });
    }

    #[test]
    fn invalid_interval_names_the_provider() {
        let source = Manual { earliest: Arc::new(AtomicU64::new(11)), latest: 10 };
        assert!(matches!(
            Clock::bounded("manual", Box::new(source)),
            Err(ClockError::InvalidInterval { provider: "manual" })
        ));
    }

    #[test]
    fn proposals_advance_above_a_recovered_floor_and_skip_reserved_slots() {
        let source = Manual { earliest: Arc::new(AtomicU64::new(19)), latest: 20 };
        let clock = Clock::bounded("manual", Box::new(source)).unwrap();
        let first = clock.proposal(0, 0, attempt_slot).unwrap();
        assert_eq!(first, pack(20).unwrap() + 1);
        let recovered = pack(40).unwrap() - 1;
        assert_eq!(clock.proposal(recovered, 0, attempt_slot).unwrap(), recovered + 2);
    }
}
