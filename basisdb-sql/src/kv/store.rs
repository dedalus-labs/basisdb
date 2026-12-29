//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL consumes one fallible snapshot and commits through the node's KV API.

use basisdb_mvcc::{KeyRange, KeyValue, Page, SharedPin, Version, VersionError};

/// An owned read view of the active store, held through transaction completion.
pub type Pinned = Box<dyn Snapshot>;

/// A failed lookup must be distinguishable from an absent key or an empty page.
pub trait Snapshot: Send + Sync {
    /// The revision used for validation of every scan on this view.
    fn version(&self) -> Version;
    /// Read one visible version at the pinned revision.
    fn get(&self, key: &[u8]) -> Result<Option<KeyValue>, KvError>;
    /// Return at most `limit` records in ascending key order.
    fn scan(&self, keys: &KeyRange, limit: usize) -> Result<Page, KvError>;
}

impl Snapshot for SharedPin {
    fn version(&self) -> Version {
        self.version()
    }
    fn get(&self, key: &[u8]) -> Result<Option<KeyValue>, KvError> {
        Ok(self.get(key))
    }
    fn scan(&self, keys: &KeyRange, limit: usize) -> Result<Page, KvError> {
        Ok(self.scan(keys, limit))
    }
}

/// The store a SQL statement reads and writes.
pub trait Kv: Send + Sync + 'static {
    /// A snapshot that sees every write acknowledged before the call.
    fn snapshot(&self) -> impl Future<Output = Result<Pinned, KvError>> + Send;

    /// Commits `batch` atomically. `Ok(false)` means a compare failed and
    /// nothing was written.
    fn commit(
        &self,
        batch: super::WriteBatch,
    ) -> impl Future<Output = Result<bool, KvError>> + Send;
}

/// A store that cannot read or commit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KvError {
    /// Validation refused the snapshot before either branch ran.
    #[error(transparent)]
    History(VersionError),
    /// Nothing was written, and another node or a later attempt may succeed.
    #[error("{0}")]
    Unavailable(String),
    /// The commit may or may not have applied.
    #[error("The outcome of the commit is unknown: {0}")]
    Ambiguous(String),
    /// The store refused the transaction as too large.
    #[error("{0}")]
    Limit(String),
    #[error("{0}")]
    Internal(String),
}

impl KvError {
    /// The Postgres error code a client sees.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::History(_) => "40001",
            Self::Unavailable(_) => "57P03",
            Self::Ambiguous(_) => "40003",
            Self::Limit(_) => "54000",
            Self::Internal(_) => "XX000",
        }
    }
}
