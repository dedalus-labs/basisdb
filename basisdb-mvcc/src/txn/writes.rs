//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Log representation of a conditional write without a failure branch.
//! A point edit and its guard share one key. A scan or an observation
//! without a matching edit still has its own predicate.

use std::collections::HashMap;
use std::ops::Bound::Included;

use serde::{Deserialize, Serialize};

use super::{Compare, CompareResult, Op, Target, Txn};
use crate::{Value, Version};

/// Atomic changes with the revision checks that authorize them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteSet {
    checks: Vec<Compare>,
    edits: Vec<Edit>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Edit {
    /// Revision zero requires absence. No revision means an unconditional
    /// edit. No value means a delete, distinct from storing a null value.
    Point {
        key: Vec<u8>,
        revision: Option<Version>,
        value: Option<Value>,
    },
    Other(Op),
}

impl From<Op> for Edit {
    fn from(op: Op) -> Self {
        match op {
            Op::Put { key, value } => Self::Point { key, revision: None, value: Some(value) },
            Op::DeleteRange { keys: (Included(key), Included(end)) } if key == end => {
                Self::Point { key, revision: None, value: None }
            }
            other => Self::Other(other),
        }
    }
}

impl WriteSet {
    /// Fold a matching predicate into each point edit. Checks are conjoined,
    /// so only the order of edits is observable. Removing each slot once
    /// keeps additional checks on the same key, even contradictory ones.
    pub fn new(mut checks: Vec<Compare>, ops: Vec<Op>) -> Self {
        let mut edits: Vec<_> = ops.into_iter().map(Edit::from).collect();
        let mut points = HashMap::with_capacity(edits.len());
        for edit in &mut edits {
            if let Edit::Point { key, revision, .. } = edit {
                points.insert(key.as_slice(), revision);
            }
        }
        checks.retain(|check| {
            if let (Target::Mod(version), CompareResult::Equal, (Included(a), Included(b))) =
                (&check.target, check.result, &check.keys)
                && a == b
                && let Some(slot) = points.remove(a.as_slice())
            {
                *slot = Some(*version);
                return false;
            }
            true
        });
        Self { checks, edits }
    }

    /// Reconstitute ordinary MVCC operations so all stores evaluate the same
    /// preconditions against the same pre-write snapshot.
    pub fn into_txn(self) -> Txn {
        let mut compares = self.checks;
        let mut success = Vec::with_capacity(self.edits.len());
        for edit in self.edits {
            let op = match edit {
                Edit::Other(op) => op,
                Edit::Point { key, revision, value } => {
                    if let Some(version) = revision {
                        compares.push(Compare {
                            keys: (Included(key.clone()), Included(key.clone())),
                            target: Target::Mod(version),
                            result: CompareResult::Equal,
                        });
                    }
                    match value {
                        Some(value) => Op::Put { key, value },
                        None => Op::DeleteRange { keys: (Included(key.clone()), Included(key)) },
                    }
                }
            };
            success.push(op);
        }
        Txn { compares, success, failure: Vec::new() }
    }
}
