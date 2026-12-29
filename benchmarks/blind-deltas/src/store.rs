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

/// Flushes and compactions. The other four of the host's eight vCPUs run the
/// writers.
const BACKGROUND_JOBS: i32 = 4;

/// Compression is off so a size on disk is a size in memory, and the
/// datasets' 10x ratio to the cap holds byte for byte. Index and filter
/// blocks live in the block cache, so the cap bounds them too; the bottom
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
    // The merge operator the store runs for both full and partial merges. Both
    // operators are associative, so folding a run of operands without the base
    // gives an operand that folds onto the base to the same result. A malformed
    // value returns `None`, which the store reports as corruption. The name is
    // the one the store records in the database's options file.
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
