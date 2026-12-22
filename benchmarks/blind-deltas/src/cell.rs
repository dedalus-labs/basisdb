//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! One cell of the matrix: a workload, a size, a durability and a write mode.

use clap::{Args, ValueEnum};
use rocksdb::WriteOptions;
use serde::{Deserialize, Serialize};

use crate::dataset::Dataset;
use crate::keys::{KeyChoice, Shard};

/// The operations a group commit gathers before one synced write.
const GROUP_COMMIT: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Read the value, compute the new one, write it back.
    Rmw,
    /// Write the argument as a merge operand without reading.
    Blind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Durability {
    /// Every operation is its own synced write.
    Sync,
    /// Every 100 operations share one synced write.
    Batch,
    /// No write-ahead log.
    NoWal,
}

impl Durability {
    pub fn group_size(self) -> usize {
        match self {
            Self::Sync | Self::NoWal => 1,
            Self::Batch => GROUP_COMMIT,
        }
    }

    pub fn write_options(self) -> WriteOptions {
        let mut options = WriteOptions::default();
        options.set_sync(self != Self::NoWal);
        options.disable_wal(self == Self::NoWal);
        options
    }
}

#[derive(Args, Clone, Serialize, Deserialize)]
pub struct Cell {
    /// A label for the memory condition, such as fits or 10x.
    #[arg(long)]
    size: String,
    #[arg(long, value_enum)]
    dataset: Dataset,
    #[arg(long, value_enum)]
    keys: KeyChoice,
    /// The number of keys the load wrote.
    #[arg(long)]
    key_count: u64,
    #[arg(long, value_enum)]
    durability: Durability,
    #[arg(long, value_enum)]
    mode: Mode,
    /// The run's index, which also seeds its writers.
    #[arg(long)]
    run: u64,
}

impl Cell {
    pub fn dataset(&self) -> Dataset {
        self.dataset
    }

    pub fn keys(&self) -> KeyChoice {
        self.keys
    }

    pub fn key_count(&self) -> u64 {
        self.key_count
    }

    pub fn durability(&self) -> Durability {
        self.durability
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    pub fn seed(&self, shard: Shard) -> u64 {
        self.run << 32 | shard.index()
    }

    /// The cell's name without its mode, which both sides of a comparison share.
    pub fn workload(&self) -> String {
        format!("{:?}-{:?} {} {:?}", self.dataset, self.keys, self.size, self.durability)
    }
}
