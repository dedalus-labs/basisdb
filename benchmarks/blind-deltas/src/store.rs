//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The store configuration every command shares, and the per-run copy of a
//! loaded database.

use std::io;
use std::path::Path;

use fs_err::{self as fs, File};
use rocksdb::checkpoint::Checkpoint;
use rocksdb::{BlockBasedOptions, Cache, DB, DBCompressionType, Options};

use crate::dataset::Dataset;
use crate::error::Result;
use crate::merge;

/// The block cache, a quarter of the 2 GiB memory cap.
const BLOCK_CACHE_BYTES: usize = 512 << 20;

const BLOOM_BITS_PER_KEY: f64 = 10.0;

/// Flushes and compactions. The other four of the host's eight vCPUs run the
/// writers.
const BACKGROUND_JOBS: i32 = 4;

/// Compression is off so a size on disk is a size in memory, and the
/// datasets' 10x ratio to the cap holds byte for byte. Index and filter
/// blocks live in the block cache, so the cap bounds them too. The bottom
/// level carries no filter, since every read looks up a key that exists.
pub fn options(dataset: Dataset) -> Options {
    let mut table = BlockBasedOptions::default();
    table.set_block_cache(&Cache::new_lru_cache(BLOCK_CACHE_BYTES));
    table.set_cache_index_and_filter_blocks(true);
    table.set_pin_l0_filter_and_index_blocks_in_cache(true);
    table.set_bloom_filter(BLOOM_BITS_PER_KEY, false);

    let mut options = Options::default();
    options.set_block_based_table_factory(&table);
    options.set_compression_type(DBCompressionType::None);
    options.set_max_background_jobs(BACKGROUND_JOBS);
    options.set_optimize_filters_for_hits(true);
    options.set_keep_log_file_num(1);
    merge::register(dataset, &mut options);
    options
}

/// Makes `dir` a copy of the loaded database at `pristine`. A checkpoint
/// hard-links the immutable SST files, so the copy is instant and the run's
/// compactions never touch the pristine files.
pub fn copy(pristine: &Path, dir: &Path, dataset: Dataset) -> Result<()> {
    let mut options = options(dataset);
    options.set_disable_auto_compactions(true);
    let db = DB::open(&options, pristine)?;
    Checkpoint::new(&db)?.create_checkpoint(dir)?;
    Ok(())
}

/// Reads every SST file in `dir` once, so the run starts with the whole
/// database in the page cache.
pub fn prewarm(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "sst") {
            io::copy(&mut File::open(&path)?, &mut io::sink())?;
        }
    }
    Ok(())
}

pub fn live_sst_bytes(db: &DB) -> Result<Option<u64>> {
    Ok(db.property_int_value("rocksdb.live-sst-files-size")?)
}
