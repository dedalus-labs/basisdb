//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! One writer thread: it picks operations from its shard, applies them in the
//! cell's mode and commits them in groups.

use std::collections::HashMap;
use std::mem;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Instant;

use hdrhistogram::Histogram;
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use rocksdb::{DB, WriteBatch, WriteOptions};

use crate::cell::{Cell, Mode};
use crate::dataset::{Dataset, FIRST_NEW_DOCUMENT};
use crate::error::{Error, Result};
use crate::keys::{Key, Keys, Shard};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Warmup,
    Measure,
    Stop,
}

/// The phase every writer of a run reads before each operation.
pub struct Signal(AtomicU8);

impl Signal {
    pub fn new() -> Self {
        Self(AtomicU8::new(Phase::Warmup as u8))
    }

    pub fn enter(&self, phase: Phase) {
        self.0.store(phase as u8, Ordering::Relaxed);
    }

    fn phase(&self) -> Phase {
        const WARMUP: u8 = Phase::Warmup as u8;
        const MEASURE: u8 = Phase::Measure as u8;
        match self.0.load(Ordering::Relaxed) {
            WARMUP => Phase::Warmup,
            MEASURE => Phase::Measure,
            _ => Phase::Stop,
        }
    }
}

/// What one writer hands back: its latencies inside the measured window, in
/// nanoseconds, and every argument it applied to a sampled key, in order.
pub struct Tally {
    latencies: Histogram<u64>,
    model: HashMap<Key, Vec<u64>>,
}

impl Tally {
    pub fn latencies(&self) -> &Histogram<u64> {
        &self.latencies
    }

    pub fn model(&self) -> &HashMap<Key, Vec<u64>> {
        &self.model
    }
}

/// The operations staged but not yet committed.
#[derive(Default)]
struct Pending {
    batch: WriteBatch,
    started: Vec<Instant>,
    /// Read-modify-write results, which a later update in the group reads
    /// instead of the stale committed value.
    values: HashMap<Key, Vec<u8>>,
}

pub struct Writer<'a> {
    db: &'a DB,
    cell: &'a Cell,
    shard: Shard,
    keys: Keys,
    rng: SmallRng,
    next_document: u64,
    pending: Pending,
    tally: Tally,
}

impl<'a> Writer<'a> {
    pub fn new(db: &'a DB, cell: &'a Cell, shard: Shard) -> Result<Self> {
        Ok(Self {
            db,
            cell,
            shard,
            keys: Keys::new(cell.keys(), cell.key_count(), shard)?,
            rng: SmallRng::seed_from_u64(cell.seed(shard)),
            next_document: FIRST_NEW_DOCUMENT + shard.index(),
            pending: Pending::default(),
            tally: Tally { latencies: Histogram::new(3)?, model: HashMap::new() },
        })
    }

    /// Writes until the signal says stop, then commits what is staged.
    pub fn run(mut self, signal: &Signal) -> Result<Tally> {
        let group_size = self.cell.durability().group_size();
        let options = self.cell.durability().write_options();
        loop {
            let phase = signal.phase();
            if phase == Phase::Stop {
                // A synced write of an empty batch would still sync the log.
                if !self.pending.started.is_empty() {
                    self.commit(&options, phase)?;
                }
                return Ok(self.tally);
            }
            let key = self.keys.pick(&mut self.rng);
            let argument = match self.cell.dataset() {
                Dataset::Counters => self.rng.random(),
                Dataset::Postings => {
                    self.next_document += self.shard.count();
                    self.next_document
                }
            };
            self.pending.started.push(Instant::now());
            self.stage(key, argument)?;
            if key.is_sampled() {
                self.tally.model.entry(key).or_default().push(argument);
            }
            if self.pending.started.len() == group_size {
                self.commit(&options, phase)?;
            }
        }
    }

    fn stage(&mut self, key: Key, argument: u64) -> Result<()> {
        match self.cell.mode() {
            Mode::Blind => self.pending.batch.merge(key.bytes(), argument.to_le_bytes()),
            Mode::Rmw => {
                let dataset = self.cell.dataset();
                let next = if let Some(value) = self.pending.values.get(&key) {
                    dataset.apply(value, argument)?
                } else {
                    let current = self.db.get_pinned(key.bytes())?;
                    let current = current.ok_or(Error::MissingKey { id: key.id() })?;
                    dataset.apply(&current, argument)?
                };
                self.pending.batch.put(key.bytes(), &next);
                self.pending.values.insert(key, next);
            }
        }
        Ok(())
    }

    /// Commits the staged group, which counts only inside the measured window.
    fn commit(&mut self, options: &WriteOptions, phase: Phase) -> Result<()> {
        self.db.write_opt(mem::take(&mut self.pending.batch), options)?;
        let done = Instant::now();
        for started in self.pending.started.drain(..) {
            if phase == Phase::Measure {
                let latency = done.duration_since(started).as_nanos();
                self.tally.latencies.record(u64::try_from(latency)?)?;
            }
        }
        self.pending.values.clear();
        Ok(())
    }
}
