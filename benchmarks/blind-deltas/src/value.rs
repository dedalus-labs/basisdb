//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The two kinds of value a key holds, as bytes on disk and in memory.

use std::cmp::Ordering;

use rocksdb::MergeOperands;

use crate::error::{Error, Result};

const WORD: usize = 8;

/// A 64-bit counter, stored as 8 little-endian bytes.
#[derive(Clone, Copy, Default)]
pub struct Counter(u64);

impl Counter {
    pub fn decode(value: &[u8]) -> Result<Self> {
        let bytes: [u8; WORD] =
            value.try_into().map_err(|_| Error::CounterLength { found: value.len() })?;
        Ok(Self(u64::from_le_bytes(bytes)))
    }

    /// Adds the operands to the base, or to zero when there is none.
    pub fn merge(base: Option<&[u8]>, operands: &MergeOperands) -> Result<Vec<u8>> {
        let mut sum = base.map(Self::decode).transpose()?.unwrap_or_default();
        for operand in operands {
            sum = sum.add(Self::decode(operand)?.get());
        }
        Ok(sum.encode())
    }

    pub fn encode(self) -> Vec<u8> {
        self.0.to_le_bytes().to_vec()
    }

    pub fn get(self) -> u64 {
        self.0
    }

    /// The sum, wrapping at 64 bits.
    pub fn add(self, amount: u64) -> Self {
        Self(self.0.wrapping_add(amount))
    }
}

/// The document ids of one term, ascending and distinct, 8 little-endian
/// bytes each.
#[derive(Default)]
pub struct Postings(Vec<u64>);

impl Postings {
    pub fn new(mut ids: Vec<u64>) -> Self {
        ids.sort_unstable();
        ids.dedup();
        Self(ids)
    }

    pub fn decode(value: &[u8]) -> Result<Self> {
        let (words, rest) = value.as_chunks::<WORD>();
        if !rest.is_empty() {
            return Err(Error::PostingsLength { found: value.len() });
        }
        Ok(Self(words.iter().map(|word| u64::from_le_bytes(*word)).collect()))
    }

    /// Adds the operands' ids to the base, or to an empty list when there is none.
    pub fn merge(base: Option<&[u8]>, operands: &MergeOperands) -> Result<Vec<u8>> {
        let mut added = Vec::new();
        for operand in operands {
            added.extend_from_slice(Self::decode(operand)?.ids());
        }
        let base = base.map(Self::decode).transpose()?.unwrap_or_default();
        Ok(base.union(&Self::new(added)).encode())
    }

    pub fn encode(&self) -> Vec<u8> {
        self.0.iter().flat_map(|id| id.to_le_bytes()).collect()
    }

    pub fn ids(&self) -> &[u64] {
        &self.0
    }

    pub fn insert(&mut self, id: u64) {
        if let Err(at) = self.0.binary_search(&id) {
            self.0.insert(at, id);
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        let (left, right) = (&self.0, &other.0);
        let mut union = Vec::with_capacity(left.len() + right.len());
        let (mut i, mut j) = (0, 0);
        while i < left.len() && j < right.len() {
            match left[i].cmp(&right[j]) {
                Ordering::Less => {
                    union.push(left[i]);
                    i += 1;
                }
                Ordering::Greater => {
                    union.push(right[j]);
                    j += 1;
                }
                Ordering::Equal => {
                    union.push(left[i]);
                    i += 1;
                    j += 1;
                }
            }
        }
        union.extend_from_slice(&left[i..]);
        union.extend_from_slice(&right[j..]);
        Self(union)
    }
}
