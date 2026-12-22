//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! One measured run: copy the loaded database, drive the writers through a
//! warmup and a measured window, then check the sampled keys.

use std::io;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use clap::{ArgAction, Args};
use fs_err::{self as fs, File};
use rocksdb::DB;
use rocksdb::checkpoint::Checkpoint;

use crate::cell::Cell;
use crate::error::{Error, Result};
use crate::host::{Snapshot, Window};
use crate::keys::Shard;
use crate::outcome::Outcome;
use crate::store;
use crate::writer::{Phase, Signal, Tally, Writer};

#[derive(Args)]
pub struct Run {
    #[command(flatten)]
    cell: Cell,
    /// The loaded database, left unchanged.
    #[arg(long)]
    pristine: PathBuf,
    /// Where the run's copy goes, which must not exist.
    #[arg(long)]
    dir: PathBuf,
    /// The block device under `dir`, as /proc/diskstats names it.
    #[arg(long)]
    device: String,
    /// Read the whole database into the page cache before the warmup.
    #[arg(long, action = ArgAction::Set)]
    prewarm: bool,
    #[arg(long, default_value_t = 4)]
    writers: u64,
    #[arg(long, default_value_t = 30)]
    warmup_seconds: u64,
    #[arg(long, default_value_t = 120)]
    measure_seconds: u64,
}

impl Run {
    pub fn run(&self) -> Result<Outcome> {
        // A wrong device name fails here, before any writer starts.
        Snapshot::take(&self.device)?;
        let mut options = store::options(self.cell.dataset());
        options.set_disable_auto_compactions(true);
        let pristine = DB::open(&options, &self.pristine)?;
        // A checkpoint hard-links the SST files, so compacting the copy leaves the original alone.
        Checkpoint::new(&pristine)?.create_checkpoint(&self.dir)?;
        drop(pristine);
        if self.prewarm {
            for entry in fs::read_dir(&self.dir)? {
                let path = entry?.path();
                if path.extension().is_some_and(|extension| extension == "sst") {
                    io::copy(&mut File::open(&path)?, &mut io::sink())?;
                }
            }
        }
        let db = DB::open(&store::options(self.cell.dataset()), &self.dir)?;
        let (window, tallies) = self.drive(&db)?;
        Outcome::collect(&self.cell, &window, &tallies, &db)
    }

    /// Runs the writers through the warmup and the measured window.
    fn drive(&self, db: &DB) -> Result<(Window, Vec<Tally>)> {
        let writers = Shard::split(self.writers)
            .map(|shard| Writer::new(db, &self.cell, shard))
            .collect::<Result<Vec<_>>>()?;
        let signal = Signal::new();
        thread::scope(|scope| {
            let running: Vec<_> =
                writers.into_iter().map(|writer| scope.spawn(|| writer.run(&signal))).collect();
            thread::sleep(Duration::from_secs(self.warmup_seconds));
            // The scope waits for the writers, so they stop before any error returns.
            let start = Snapshot::take(&self.device);
            signal.enter(Phase::Measure);
            thread::sleep(Duration::from_secs(self.measure_seconds));
            signal.enter(Phase::Stop);
            let end = Snapshot::take(&self.device);
            let tallies = running
                .into_iter()
                .map(|writer| writer.join().map_err(|_| Error::WriterPanicked)?)
                .collect::<Result<_>>()?;
            Ok((Window::between(start?, end?), tallies))
        })
    }
}
