//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The store configuration every command shares.

use rocksdb::{BlockBasedOptions, Cache, DB, DBCompressionType, Options};

use crate::dataset::Dataset;
use crate::error::Result;
use crate::value::{Counter, Postings};

/// The block cache, a quarter of the 2 GiB memory cap.
const BLOCK_CACHE_BYTES: usize = 512 << 20;

const BLOOM_BITS_PER_KEY: f64 = 10.0;

/// Flushes and compactions get half of the host's eight vCPUs.
const BACKGROUND_JOBS: i32 = 4;

/// The options for `dataset`, with a merge operator that folds blind writes.
pub fn options(dataset: Dataset) -> Options {
    let mut table = BlockBasedOptions::default();
    table.set_block_cache(&Cache::new_lru_cache(BLOCK_CACHE_BYTES));
    // In the block cache, index and filter blocks count against the memory cap.
    table.set_cache_index_and_filter_blocks(true);
    table.set_pin_l0_filter_and_index_blocks_in_cache(true);
    table.set_bloom_filter(BLOOM_BITS_PER_KEY, false);

    let mut options = Options::default();
    options.set_block_based_table_factory(&table);
    // Uncompressed, a size on disk is a size in memory.
    options.set_compression_type(DBCompressionType::None);
    options.set_max_background_jobs(BACKGROUND_JOBS);
    // Every read finds its key, so a filter on the bottom level saves nothing.
    options.set_optimize_filters_for_hits(true);
    options.set_keep_log_file_num(1);
    // Both operators are associative, so one function serves full and partial merges.
    match dataset {
        Dataset::Counters => {
            options.set_merge_operator_associative("counter-add", |_key, base, operands| {
                Counter::merge(base, operands).ok()
            });
        }
        Dataset::Postings => {
            options.set_merge_operator_associative("posting-union", |_key, base, operands| {
                Postings::merge(base, operands).ok()
            });
        }
    }
    options
}

pub fn live_sst_bytes(db: &DB) -> Result<Option<u64>> {
    Ok(db.property_int_value("rocksdb.live-sst-files-size")?)
}
