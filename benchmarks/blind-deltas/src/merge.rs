//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The merge operators the store folds blind writes with. An operand is 8
//! little-endian bytes: one amount, or a list of one document id.
//!
//! Both are associative, so folding a run of operands without the base gives
//! an operand that folds onto the base to the same result. One function
//! therefore serves full and partial merges. A malformed value returns `None`,
//! which the store reports as corruption.

use rocksdb::{MergeOperands, Options};

use crate::dataset::Dataset;
use crate::error::Result;
use crate::value::{Counter, Postings};

/// Registers the dataset's operator. The store records its name on disk.
pub fn register(dataset: Dataset, options: &mut Options) {
    match dataset {
        Dataset::Counters => {
            options.set_merge_operator_associative("counter-add", |_key, base, operands| {
                add_counters(base, operands).ok()
            });
        }
        Dataset::Postings => {
            options.set_merge_operator_associative("posting-union", |_key, base, operands| {
                unite_postings(base, operands).ok()
            });
        }
    }
}

fn add_counters(base: Option<&[u8]>, operands: &MergeOperands) -> Result<Vec<u8>> {
    let mut sum = base.map(Counter::decode).transpose()?.unwrap_or_default();
    for operand in operands {
        sum = sum.add(Counter::decode(operand)?.get());
    }
    Ok(sum.encode())
}

fn unite_postings(base: Option<&[u8]>, operands: &MergeOperands) -> Result<Vec<u8>> {
    let mut added = Vec::new();
    for operand in operands {
        added.extend_from_slice(Postings::decode(operand)?.ids());
    }
    let base = base.map(Postings::decode).transpose()?.unwrap_or_default();
    Ok(base.union(&Postings::new(added)).encode())
}
