//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::path::PathBuf;
use std::thread;
use std::time::Instant;

use clap::Args;
use fs_err as fs;
use rocksdb::{DB, IngestExternalFileOptions, SstFileWriter};
use serde::Serialize;

use crate::dataset::Dataset;
use crate::error::{Error, Result};
use crate::keys::Key;
use crate::store;

#[derive(Args)]
pub struct Load {
    #[arg(long)]
    dir: PathBuf,
    #[arg(long, value_enum)]
    dataset: Dataset,
    #[arg(long)]
    key_count: u64,
    /// SST files to write. More files mean smaller ones.
    #[arg(long)]
    files: u64,
    #[arg(long, default_value_t = 8)]
    threads: usize,
}

#[derive(Serialize)]
pub struct Loaded {
    dataset: Dataset,
    keys: u64,
    files: u64,
    seconds: f64,
    live_sst_bytes: Option<u64>,
}

impl Load {
    /// Writes the keys with their base values into `files` sorted SST files,
    /// `threads` at a time, and ingests them into a new database at `dir`.
    /// Ingested files go straight to the bottom level, so the load leaves the
    /// database fully compacted, the same state for every run.
    pub fn run(&self) -> Result<Loaded> {
        let started = Instant::now();
        let staging = self.dir.join("staging");
        fs::create_dir_all(&staging)?;
        let paths: Vec<PathBuf> =
            (0..self.files).map(|file| staging.join(format!("{file:05}.sst"))).collect();
        thread::scope(|scope| {
            let writers: Vec<_> = (0..self.threads)
                .map(|first| {
                    let paths = &paths;
                    scope.spawn(move || -> Result<()> {
                        let options = store::options(self.dataset);
                        let files = (0..self.files).zip(paths);
                        for (file, path) in files.skip(first).step_by(self.threads) {
                            let mut writer = SstFileWriter::create(&options);
                            writer.open(path)?;
                            let start = file * self.key_count / self.files;
                            let end = (file + 1) * self.key_count / self.files;
                            for key in (start..end).map(Key::new) {
                                writer.put(key.bytes(), self.dataset.base_value(key))?;
                            }
                            writer.finish()?;
                        }
                        Ok(())
                    })
                })
                .collect();
            writers
                .into_iter()
                .try_for_each(|writer| writer.join().map_err(|_| Error::WriterPanicked)?)
        })?;

        let mut options = store::options(self.dataset);
        options.create_if_missing(true);
        let db = DB::open(&options, &self.dir)?;
        let mut ingest = IngestExternalFileOptions::default();
        ingest.set_move_files(true);
        db.ingest_external_file_opts(&ingest, paths)?;
        fs::remove_dir(&staging)?;
        Ok(Loaded {
            dataset: self.dataset,
            keys: self.key_count,
            files: self.files,
            seconds: started.elapsed().as_secs_f64(),
            live_sst_bytes: store::live_sst_bytes(&db)?,
        })
    }
}
