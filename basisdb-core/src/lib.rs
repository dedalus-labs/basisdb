//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The shared data model and pure operations used by BasisDB dialects.

pub mod catalog;
pub mod json_update;
pub mod keys;
pub mod mutation;
pub mod record;
pub mod txn;
pub mod value;
pub mod write;

pub use mutation::{MAX_VALUE_BYTES, Mutation};
pub use value::{JsonError, OrderedF64, PathError, PathSeg, Value};
