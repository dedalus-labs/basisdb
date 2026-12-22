//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! What one run reports: one JSON line in the results file.

use hdrhistogram::Histogram;
use rocksdb::DB;
use serde::{Deserialize, Serialize};

use crate::cell::Cell;
use crate::dataset::Dataset;
use crate::error::{Error, Result};
use crate::host::{Usage, Window};
use crate::store;
use crate::writer::Tally;

#[derive(Clone, Serialize, Deserialize)]
pub struct Outcome {
    cell: Cell,
    #[serde(flatten)]
    speed: Speed,
    #[serde(flatten)]
    usage: Usage,
    compaction: String,
    live_sst_bytes: Option<u64>,
    #[serde(flatten)]
    check: Check,
}

impl Outcome {
    pub fn collect(cell: &Cell, window: &Window, tallies: &[Tally], db: &DB) -> Result<Self> {
        let speed = Speed::measure(window, tallies)?;
        // Compaction outlives the window, so its totals follow the check, as in the recorded runs.
        let check = Check::read(db, cell.dataset(), tallies)?;
        let stats = db.property_value("rocksdb.stats")?.unwrap_or_default();
        let compaction = stats
            .lines()
            .find(|line| line.starts_with("Cumulative compaction:"))
            .ok_or(Error::NoCompactionLine)?;
        Ok(Self {
            cell: cell.clone(),
            speed,
            usage: window.usage(),
            compaction: compaction.to_owned(),
            live_sst_bytes: store::live_sst_bytes(db)?,
            check,
        })
    }

    pub fn cell(&self) -> &Cell {
        &self.cell
    }

    pub fn speed(&self) -> &Speed {
        &self.speed
    }

    pub fn usage(&self) -> &Usage {
        &self.usage
    }

    pub fn compaction(&self) -> &str {
        &self.compaction
    }

    pub fn check(&self) -> &Check {
        &self.check
    }
}

/// The operations committed in the window, and their latency from the start
/// of an operation to the end of the write that committed it.
#[derive(Clone, Serialize, Deserialize)]
pub struct Speed {
    ops: u64,
    seconds: f64,
    ops_per_second: f64,
    p50_us: f64,
    p99_us: f64,
}

impl Speed {
    fn measure(window: &Window, tallies: &[Tally]) -> Result<Self> {
        let mut latencies = Histogram::<u64>::new(3)?;
        for tally in tallies {
            latencies.add(tally.latencies())?;
        }
        #[expect(clippy::cast_precision_loss, reason = "A latency is far below 2^53 ns.")]
        let micros = |quantile: f64| latencies.value_at_quantile(quantile) as f64 / 1e3;
        Ok(Self {
            ops: latencies.len(),
            seconds: window.seconds(),
            ops_per_second: window.per_second(latencies.len()),
            p50_us: micros(0.50),
            p99_us: micros(0.99),
        })
    }

    pub fn ops_per_second(&self) -> f64 {
        self.ops_per_second
    }

    pub fn p50_us(&self) -> f64 {
        self.p50_us
    }

    pub fn p99_us(&self) -> f64 {
        self.p99_us
    }
}

/// The sampled keys read back after the window.
#[derive(Clone, Serialize, Deserialize)]
pub struct Check {
    checked_keys: usize,
    mismatches: usize,
}

impl Check {
    /// Reads every sampled key the run touched and compares it with the model.
    fn read(db: &DB, dataset: Dataset, tallies: &[Tally]) -> Result<Self> {
        let mut check = Self { checked_keys: 0, mismatches: 0 };
        for (key, arguments) in tallies.iter().flat_map(Tally::model) {
            let found = db.get_pinned(key.bytes())?;
            let expected = dataset.expected(*key, arguments)?;
            check.checked_keys += 1;
            check.mismatches += usize::from(found.as_deref() != Some(expected.as_slice()));
        }
        if check.checked_keys == 0 {
            return Err(Error::NothingChecked);
        }
        Ok(check)
    }

    pub fn checked_keys(&self) -> usize {
        self.checked_keys
    }

    pub fn verdict(&self) -> Result<()> {
        if self.mismatches > 0 {
            let Self { checked_keys: checked, mismatches } = *self;
            return Err(Error::Mismatch { checked, mismatches });
        }
        Ok(())
    }
}
