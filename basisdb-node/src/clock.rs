//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Assigning revisions and waiting for bounded time.

use std::fs::{File, OpenOptions};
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

/// The source of commit timestamps for a cluster. Index revisions are
/// available for deployments that have yet to activate time revisions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "kebab-case", deny_unknown_fields)]
pub enum TimeConfig {
    /// Compatibility mode with range-local log revisions.
    #[default]
    LogIndex,
    /// Process-wide monotonic time for one stable replica.
    Local,
    /// A clock daemon publishes time bounds through ClockBound shared memory.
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
}

impl TimeConfig {
    /// Whether this configuration continues to assign log-index revisions.
    pub fn is_legacy(&self) -> bool {
        *self == Self::LogIndex
    }
}

#[derive(Debug, Error)]
pub(crate) enum ClockError {
    #[error("local time requires one configured replica with stable storage")]
    LocalNeedsStandalone,
    #[error("local time could not exclusively lock the data directory")]
    DataLock(#[source] std::io::Error),
    #[error("the {provider} clock is unavailable: {source}")]
    Provider { provider: &'static str, source: basistime::TimeError },
    #[error("the clock returned an invalid or out-of-range timestamp interval")]
    Bounds,
    #[error("the timestamp space is exhausted")]
    Exhausted,
    #[error("the timestamp did not pass the clock's earliest bound before the deadline")]
    Wait,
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
    Bounded { name: &'static str, source: Box<dyn basistime::TimeProvider>, earliest: AtomicU64 },
}

impl Clock {
    pub(crate) fn open(config: &NodeConfig) -> Result<Option<Self>, ClockError> {
        let provider = match config.time {
            TimeConfig::LogIndex => return Ok(None),
            TimeConfig::Local => {
                if config.join
                    || config.peers.len() != 1
                    || !matches!(config.durability, crate::Durability::Stable)
                {
                    return Err(ClockError::LocalNeedsStandalone);
                }
                let data = std::path::Path::new(config.storage.data_dir.as_str());
                std::fs::create_dir_all(data).map_err(ClockError::DataLock)?;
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
        let clock = Self::Bounded { name, source, earliest: AtomicU64::new(0) };
        clock.bounds()?;
        Ok(Some(clock))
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
        let Self::Bounded { earliest: observed, .. } = self else {
            self.observe(revision);
            return Ok(());
        };
        let deadline = Instant::now() + COMMIT_WAIT_TIMEOUT;
        let target = revision >> LOGICAL_BITS;
        loop {
            if observed.load(Ordering::Acquire) > target {
                return Ok(());
            }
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
    fn bounds(&self) -> Result<(u64, u64), ClockError> {
        match self {
            Self::Local { .. } => {
                let time = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| ClockError::Bounds)?;
                let us = u64::try_from(time.as_micros()).map_err(|_| ClockError::Bounds)?;
                pack(us)?;
                Ok((us, us))
            }
            Self::Bounded { name, source, earliest: observed } => {
                let reading = source
                    .now_interval()
                    .map_err(|source| ClockError::Provider { provider: *name, source })?;
                let earliest = u64::try_from(reading.earliest.0).map_err(|_| ClockError::Bounds)?;
                let latest = u64::try_from(reading.latest.0).map_err(|_| ClockError::Bounds)?;
                if earliest > latest || latest > MAX_TIME {
                    return Err(ClockError::Bounds);
                }
                observed.fetch_max(earliest, Ordering::AcqRel);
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
