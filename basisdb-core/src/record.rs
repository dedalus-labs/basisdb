//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use serde::{Deserialize, Serialize};

use crate::Value;

/// On one Raft range this is the applying log index.
pub type Version = u64;

/// A key's value and etcd's per-key metadata. The entry's own version is its
/// mod revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub value: Value,
    /// The version of the put that created the key since its last delete.
    pub create_revision: Version,
    /// Puts since creation: 1 for the creating put.
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyValue {
    pub key: Vec<u8>,
    pub mod_revision: Version,
    pub record: Record,
}

/// Live keys in key order, and whether the limit cut off more.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Page {
    pub kvs: Vec<KeyValue>,
    pub more: bool,
}

/// One put, or a delete when `record` is `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub key: Vec<u8>,
    pub revision: Version,
    pub record: Option<Record>,
}
