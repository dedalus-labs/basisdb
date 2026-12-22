//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Everything that stops a load, a run or a summary.

use std::num::TryFromIntError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("reading the process's CPU time")]
    CpuTime(#[from] nix::Error),
    #[error("the store refused an operation")]
    Store(#[from] rocksdb::Error),
    #[error("a run is not valid JSON")]
    Json(#[from] serde_json::Error),
    #[error("creating a latency histogram")]
    Histogram(#[from] hdrhistogram::CreationError),
    #[error("recording a latency")]
    Record(#[from] hdrhistogram::RecordError),
    #[error("merging the writers' latencies")]
    Merge(#[from] hdrhistogram::AdditionError),
    #[error("choosing keys by Zipf")]
    Zipf(#[from] rand_distr::ZipfError),
    #[error("a count does not fit its type")]
    Range(#[from] TryFromIntError),
    #[error("/proc/diskstats has no device {device}")]
    UnknownDevice { device: String },
    #[error("/proc/diskstats has no number in field {field} of {device}")]
    DeviceField { device: String, field: usize },
    #[error("a counter is 8 bytes, found {found}")]
    CounterLength { found: usize },
    #[error("a posting list is a multiple of 8 bytes, found {found}")]
    PostingsLength { found: usize },
    #[error("{keys} keys do not split evenly over {shards} writers")]
    UnevenShards { keys: u64, shards: u64 },
    #[error("{keys} keys per writer reach the scramble prime")]
    ShardTooLarge { keys: u64 },
    #[error("key {id} is missing, so the load wrote fewer keys than this run expects")]
    MissingKey { id: u64 },
    #[error("a writer thread panicked")]
    WriterPanicked,
    #[error("the run touched no sampled key, so nothing was checked")]
    NothingChecked,
    #[error("{mismatches} of {checked} checked keys differ from the model")]
    Mismatch { checked: usize, mismatches: usize },
    #[error("the store reports no cumulative compaction line")]
    NoCompactionLine,
    #[error("runs failed the correctness check: {cells}")]
    FailedRuns { cells: String },
    #[error("{workload} has no {mode:?} runs to compare")]
    MissingMode { workload: String, mode: crate::cell::Mode },
}
