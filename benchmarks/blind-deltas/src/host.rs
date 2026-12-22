//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Counters the kernel keeps for the device and the process, read at the
//! edges of the measured window.

use std::time::{Duration, Instant};

use fs_err as fs;
use nix::sys::resource::{UsageWho, getrusage};
use nix::sys::time::TimeVal;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// The kernel counts sectors of 512 bytes whatever the device's own size.
const SECTOR_BYTES: u64 = 512;

/// The cumulative I/O counters of one block device.
struct Disk {
    reads: u64,
    read_sectors: u64,
    writes: u64,
    write_sectors: u64,
}

impl Disk {
    /// Reads the device's line of /proc/diskstats. Counting from 1, field 3 is
    /// its name, and 4, 6, 8 and 10 are reads, sectors read, writes and
    /// sectors written.
    fn read(device: &str) -> Result<Self> {
        let stats = fs::read_to_string("/proc/diskstats")?;
        let line = stats
            .lines()
            .find(|line| line.split_whitespace().nth(2) == Some(device))
            .ok_or_else(|| Error::UnknownDevice { device: device.to_owned() })?;
        let counter = |field: usize| {
            line.split_whitespace()
                .nth(field - 1)
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| Error::DeviceField { device: device.to_owned(), field })
        };
        Ok(Self {
            reads: counter(4)?,
            read_sectors: counter(6)?,
            writes: counter(8)?,
            write_sectors: counter(10)?,
        })
    }
}

/// The counters at one instant. `busy` is the CPU time of every thread of
/// this process, user and system.
pub struct Snapshot {
    at: Instant,
    disk: Disk,
    busy: Duration,
}

impl Snapshot {
    pub fn take(device: &str) -> Result<Self> {
        let at = Instant::now();
        let disk = Disk::read(device)?;
        let usage = getrusage(UsageWho::RUSAGE_SELF)?;
        let duration = |time: TimeVal| -> Result<Duration> {
            Ok(Duration::new(u64::try_from(time.tv_sec())?, u32::try_from(time.tv_usec())? * 1000))
        };
        let busy = duration(usage.user_time())? + duration(usage.system_time())?;
        Ok(Self { at, disk, busy })
    }
}

/// The measured window.
pub struct Window {
    start: Snapshot,
    end: Snapshot,
}

impl Window {
    pub fn between(start: Snapshot, end: Snapshot) -> Self {
        Self { start, end }
    }

    pub fn seconds(&self) -> f64 {
        self.end.at.duration_since(self.start.at).as_secs_f64()
    }

    #[expect(clippy::cast_precision_loss, reason = "A count over 2^53 would take years to reach.")]
    pub fn per_second(&self, count: u64) -> f64 {
        count as f64 / self.seconds()
    }

    pub fn usage(&self) -> Usage {
        let (start, end) = (&self.start.disk, &self.end.disk);
        let megabytes = |sectors: u64| self.per_second(sectors * SECTOR_BYTES) / 1e6;
        let busy = self.end.busy.saturating_sub(self.start.busy);
        Usage {
            read_iops: self.per_second(end.reads - start.reads),
            read_mb_per_second: megabytes(end.read_sectors - start.read_sectors),
            write_iops: self.per_second(end.writes - start.writes),
            write_mb_per_second: megabytes(end.write_sectors - start.write_sectors),
            cpu_percent: 100.0 * busy.as_secs_f64() / self.seconds(),
        }
    }
}

/// What the device and the CPUs did per second of the window.
#[derive(Clone, Serialize, Deserialize)]
pub struct Usage {
    read_iops: f64,
    read_mb_per_second: f64,
    write_iops: f64,
    write_mb_per_second: f64,
    cpu_percent: f64,
}

impl Usage {
    pub fn read_iops(&self) -> f64 {
        self.read_iops
    }

    pub fn read_mb_per_second(&self) -> f64 {
        self.read_mb_per_second
    }

    pub fn write_iops(&self) -> f64 {
        self.write_iops
    }

    pub fn write_mb_per_second(&self) -> f64 {
        self.write_mb_per_second
    }

    /// 100 is one core.
    pub fn cpu_percent(&self) -> f64 {
        self.cpu_percent
    }
}
