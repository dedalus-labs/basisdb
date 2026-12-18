//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! One admitted SQL transaction is one MVCC apply, even when its indexes
//! make it much larger than an individual client request. The proof travels
//! with the transaction: stores cannot receive unchecked mutations.

use std::ops::Bound::{Excluded, Included};

use basisdb_mvcc::txn::WriteSet;
use basisdb_mvcc::value::ValueBudget;
use basisdb_mvcc::{KeyRange, Op, Target, Txn};

use super::{KvError, keys};

pub use basisdb_mvcc::txn::MAX_BATCH_BYTES;

/// Bound execution work independently of the encoded size. A large number
/// of very short keys can otherwise fit a small serialized transaction.
const MAX_ITEMS: usize = 65_536;

/// Validated revision predicates and final edits for one SQL keyspace.
/// SQL reports rows at execution time. Only the commit decision is needed.
#[derive(Debug)]
pub struct WriteBatch {
    writes: WriteSet,
    put_bytes: usize,
}

impl WriteBatch {
    /// Uncompressed key and value bytes to charge against store capacity.
    pub fn put_bytes(&self) -> usize {
        self.put_bytes
    }

    /// The exact representation sized during admission.
    pub fn into_writes(self) -> WriteSet {
        self.writes
    }

    /// The transaction evaluated by an in-process store.
    pub fn into_txn(self) -> Txn {
        self.writes.into_txn()
    }
}

impl TryFrom<Txn> for WriteBatch {
    type Error = KvError;

    fn try_from(txn: Txn) -> Result<Self, KvError> {
        if !txn.failure.is_empty() {
            return Err(KvError::Internal("SQL has no failure branch".into()));
        }
        if txn.compares.len() > MAX_ITEMS || txn.success.len() > MAX_ITEMS {
            return Err(KvError::Limit(format!(
                "SQL transaction exceeds {MAX_ITEMS} comparisons or edits"
            )));
        }
        for compare in &txn.compares {
            if !matches!(compare.target, Target::Mod(_) | Target::Create(_) | Target::Version(_)) {
                return Err(KvError::Internal("SQL compares only revisions".into()));
            }
            span(&compare.keys)?;
        }
        let mut put_bytes = 0usize;
        for op in &txn.success {
            match op {
                Op::Put { key: k, value } => {
                    key(k)?;
                    ValueBudget::check(value).map_err(|e| KvError::Limit(e.to_string()))?;
                    put_bytes = put_bytes
                        .checked_add(k.len() + value.payload_bytes())
                        .ok_or_else(|| KvError::Limit("SQL write size overflow".into()))?;
                }
                Op::DeleteRange { keys } => span(keys)?,
                _ => return Err(KvError::Internal("SQL writes only puts and deletes".into())),
            }
        }
        basisdb_mvcc::txn::check_writes(&txn.success)
            .map_err(|e| KvError::Internal(e.to_string()))?;
        let writes = WriteSet::new(txn.compares, txn.success);
        let bytes = postcard::experimental::serialized_size(&writes)
            .map_err(|e| KvError::Internal(format!("cannot size SQL transaction: {e}")))?;
        if bytes > MAX_BATCH_BYTES {
            return Err(KvError::Limit(format!(
                "SQL transaction encodes to {bytes} bytes, above {MAX_BATCH_BYTES}"
            )));
        }
        Ok(Self { writes, put_bytes })
    }
}

fn key(key: &[u8]) -> Result<(), KvError> {
    if !key.starts_with(keys::PREFIX) {
        return Err(KvError::Internal("key outside SQL range".into()));
    }
    if key.len() > basisdb_mvcc::MAX_STORE_KEY_BYTES {
        return Err(KvError::Limit("SQL key too large".into()));
    }
    Ok(())
}

fn span(range: &KeyRange) -> Result<(), KvError> {
    match range {
        (Included(start), Included(end)) if start == end => key(start),
        (Included(start), Excluded(end)) if start < end => {
            key(start)?;
            if end == keys::END {
                return Ok(());
            }
            key(end)
        }
        _ => Err(KvError::Internal("invalid SQL key range".into())),
    }
}

#[cfg(test)]
mod tests;
