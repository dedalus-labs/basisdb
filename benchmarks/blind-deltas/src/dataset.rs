//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The two datasets, their values and the model the correctness check
//! compares against.
//!
//! An operation is a key and an argument. A counter's argument is the amount
//! to add. A posting's argument is the document id to add to the term's list.
//! Either way the blind operand is the argument as 8 little-endian bytes, and
//! a posting operand is a list of one id.

use std::collections::BTreeSet;

use clap::ValueEnum;
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::keys::Key;
use crate::value::{Counter, Postings};

/// The ids each term's posting list holds after the load. 64 ids of 8 bytes
/// make a 512-byte value.
const BASE_POSTINGS: usize = 64;

/// Loaded document ids lie below this bound and new ones above it, so a new
/// id lands at the end of its list, as an indexer's increasing ids do.
pub const FIRST_NEW_DOCUMENT: u64 = 1 << 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Dataset {
    Counters,
    Postings,
}

impl Dataset {
    /// The value the load writes for `key`.
    pub fn base_value(self, key: Key) -> Vec<u8> {
        match self {
            Self::Counters => Counter::default().encode(),
            Self::Postings => {
                let mut rng = SmallRng::seed_from_u64(key.id());
                let ids = (0..BASE_POSTINGS).map(|_| rng.random_range(0..FIRST_NEW_DOCUMENT));
                Postings::new(ids.collect()).encode()
            }
        }
    }

    /// The read-modify-write step: the value after applying `argument` to
    /// `current`.
    pub fn apply(self, current: &[u8], argument: u64) -> Result<Vec<u8>> {
        match self {
            Self::Counters => Ok(Counter::decode(current)?.add(argument).encode()),
            Self::Postings => {
                let mut postings = Postings::decode(current)?;
                postings.insert(argument);
                Ok(postings.encode())
            }
        }
    }

    /// The value `key` must hold after the load and then every argument in
    /// `arguments`, computed without the merge operator or `apply`, so the
    /// check tests them rather than repeating them.
    pub fn expected(self, key: Key, arguments: &[u64]) -> Result<Vec<u8>> {
        let base = self.base_value(key);
        match self {
            Self::Counters => {
                let base = Counter::decode(&base)?.get();
                let sum = arguments.iter().fold(base, |sum, amount| sum.wrapping_add(*amount));
                Ok(sum.to_le_bytes().to_vec())
            }
            Self::Postings => {
                let mut ids: BTreeSet<u64> =
                    Postings::decode(&base)?.ids().iter().copied().collect();
                ids.extend(arguments);
                Ok(ids.into_iter().flat_map(u64::to_le_bytes).collect())
            }
        }
    }
}
