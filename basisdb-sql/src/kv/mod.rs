//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Snapshots and transactions over the active store.

pub mod keys;
mod memory;
mod store;

pub use memory::Memory;
pub use store::{Kv, KvError, Pinned, Snapshot};
