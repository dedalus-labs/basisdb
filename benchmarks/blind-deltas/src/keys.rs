//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The key space, how it splits between writers and how a writer picks keys.

use clap::ValueEnum;
use rand::RngExt;
use rand::rngs::SmallRng;
use rand_distr::{Distribution, Zipf};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// The Zipf exponent of both skewed workloads, the usual benchmark default.
const ZIPF_EXPONENT: f64 = 0.99;

/// One key in this many is in the model the check compares against.
const SAMPLE_ONE_IN: u64 = 64;

/// A prime larger than any shard's key count, so multiplying by it modulo
/// the count is a bijection. It scatters the hot ranks of a Zipf shard
/// across the key space instead of packing them into adjacent blocks.
const SCRAMBLE: u128 = 2_654_435_761;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key(u64);

impl Key {
    pub fn new(id: u64) -> Self {
        Self(id)
    }

    pub fn id(self) -> u64 {
        self.0
    }

    /// Big-endian, so byte order is id order.
    pub fn bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }

    /// Whether the key is in the model. A 64-bit finalizer hashes the id, so
    /// the sample covers every shard and every rank.
    pub fn is_sampled(self) -> bool {
        let mut hash = self.0;
        hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (hash ^ (hash >> 31)).is_multiple_of(SAMPLE_ONE_IN)
    }
}

/// One writer's share of the keys: the ids congruent to `index` modulo
/// `count`. No two writers touch a key, so a read-modify-write needs no lock.
#[derive(Clone, Copy)]
pub struct Shard {
    index: u64,
    count: u64,
}

impl Shard {
    pub fn split(count: u64) -> impl Iterator<Item = Self> {
        (0..count).map(move |index| Self { index, count })
    }

    pub fn index(self) -> u64 {
        self.index
    }

    pub fn count(self) -> u64 {
        self.count
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyChoice {
    Uniform,
    Zipf,
}

/// Picks from the `count` keys of one shard.
pub struct Keys {
    sampler: Sampler,
    shard: Shard,
    count: u64,
}

enum Sampler {
    Uniform,
    Zipf(Zipf<f64>),
}

impl Keys {
    pub fn new(choice: KeyChoice, keys: u64, shard: Shard) -> Result<Self> {
        if !keys.is_multiple_of(shard.count) {
            return Err(Error::UnevenShards { keys, shards: shard.count });
        }
        let count = keys / shard.count;
        if u128::from(count) >= SCRAMBLE {
            return Err(Error::ShardTooLarge { keys: count });
        }
        #[expect(clippy::cast_precision_loss, reason = "The scramble prime bounds it below 2^53.")]
        let sampler = match choice {
            KeyChoice::Uniform => Sampler::Uniform,
            KeyChoice::Zipf => Sampler::Zipf(Zipf::new(count as f64, ZIPF_EXPONENT)?),
        };
        Ok(Self { sampler, shard, count })
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "Zipf ranks run from 1 to the shard's key count."
    )]
    pub fn pick(&self, rng: &mut SmallRng) -> Key {
        let rank = match &self.sampler {
            Sampler::Uniform => rng.random_range(0..self.count),
            Sampler::Zipf(zipf) => zipf.sample(rng) as u64 - 1,
        };
        let local = (u128::from(rank) * SCRAMBLE % u128::from(self.count)) as u64;
        Key(local * self.shard.count + self.shard.index)
    }
}
