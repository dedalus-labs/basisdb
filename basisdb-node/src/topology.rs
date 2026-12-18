//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Replicated ownership and merge decisions.

use std::collections::BTreeMap;

use dedalus_raft::LogIndex;
use serde::{Deserialize, Serialize};

use crate::directory::Descriptor;
use crate::range::{META_RANGE, RangeId};

/// A merge is identified by the right group's committed fence entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct MergeId {
    pub(crate) right: RangeId,
    pub(crate) fence_index: LogIndex,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MergePair {
    pub(crate) left: Descriptor,
    pub(crate) right: Descriptor,
}

impl MergePair {
    pub(crate) fn merged(&self) -> Option<Descriptor> {
        if self.left.id == META_RANGE
            || self.right.id == META_RANGE
            || self.left.id == self.right.id
            || self.left.span.end.as_deref() != Some(self.right.span.start.as_slice())
        {
            return None;
        }
        let mut result = self.left.clone();
        result.generation = result.generation.checked_add(1)?;
        result.span.end.clone_from(&self.right.span.end);
        Some(result)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MergeFence {
    pub(crate) id: MergeId,
    pub(crate) pair: MergePair,
    pub(crate) closed: u64,
    pub(crate) live_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MergeInstall {
    pub(crate) fence: MergeFence,
    pub(crate) manifest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum MergeDecision {
    Aborted,
    Committed { index: LogIndex, pair: MergePair },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Split {
    pub(crate) previous: Descriptor,
    pub(crate) at: Vec<u8>,
    pub(crate) child: RangeId,
}

impl Split {
    pub(crate) fn children(&self) -> Option<(Descriptor, Descriptor)> {
        let previous = &self.previous;
        if previous.id == META_RANGE
            || self.child == META_RANGE
            || self.child == previous.id
            || self.at <= previous.span.start
            || previous.span.end.as_ref().is_some_and(|end| &self.at >= end)
        {
            return None;
        }
        let mut left = previous.clone();
        left.generation = left.generation.checked_add(1)?;
        let mut right = left.clone();
        left.span.end = Some(self.at.clone());
        right.id = self.child;
        right.span.start.clone_from(&self.at);
        Some((left, right))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Topology {
    /// Explicitly recorded when this state machine changes ownership.
    pub(crate) owner: Option<Descriptor>,
    pub(crate) fence: Option<MergeFence>,
    pub(crate) decisions: BTreeMap<MergeId, MergeDecision>,
    pub(crate) retired: Option<MergeId>,
    pub(crate) retired_at: LogIndex,
    pub(crate) unpublished: Option<MergeId>,
    /// A topology checkpoint can advance the MVCC revision beyond its Raft
    /// position. Later commands continue increasing from this revision.
    pub(crate) revision: u64,
    pub(crate) split: Option<Split>,
    /// The left group has drained writes ahead of this merge decision.
    pub(crate) preparing: Option<MergeId>,
}

impl Topology {
    pub(crate) fn blocks_changes(&self) -> bool {
        self.fence.is_some() || self.retired.is_some()
    }
}

#[cfg(test)]
mod tests {
    use hegel::{TestCase, generators as gs};

    use super::*;
    use crate::range::Span;

    #[hegel::test]
    #[allow(clippy::expect_used)]
    fn merge_ownership_is_exhaustive_at_each_crash_boundary(tc: TestCase) {
        let boundary = tc.draw(gs::integers::<u8>().min_value(1));
        let crash_before = tc.draw(gs::integers::<u8>().max_value(4));
        let abort = tc.draw(gs::booleans());
        let split = Split {
            previous: Descriptor {
                id: RangeId(1),
                generation: 1,
                span: Span { start: Vec::new(), end: None },
            },
            at: vec![boundary],
            child: RangeId(2),
        };
        let (left, right) = split.children().expect("generated split is valid");
        let pair = MergePair { left, right };
        let id = MergeId { right: pair.right.id, fence_index: 2 };
        let mut source = Topology::default();
        let mut destination = Topology::default();
        for phase in 0..=4 {
            if phase == crash_before {
                source = postcard::from_bytes(
                    &postcard::to_stdvec(&source).expect("encode source state"),
                )
                .expect("decode source state");
                destination = postcard::from_bytes(
                    &postcard::to_stdvec(&destination).expect("encode destination state"),
                )
                .expect("decode destination state");
            }
            match phase {
                1 => {
                    source.fence =
                        Some(MergeFence { id, pair: pair.clone(), closed: 1, live_bytes: 0 });
                }
                2 if abort => _ = destination.decisions.insert(id, MergeDecision::Aborted),
                2 => {
                    destination.owner = pair.merged();
                    destination
                        .decisions
                        .insert(id, MergeDecision::Committed { index: 3, pair: pair.clone() });
                }
                4 if abort => source.fence = None,
                4 => source.retired = Some(id),
                _ => {}
            }
            let left = destination.owner.as_ref().unwrap_or(&pair.left);
            for key in 0..=u8::MAX {
                let key = [key];
                let owns = |descriptor: &Descriptor| {
                    key.as_slice() >= descriptor.span.start.as_slice()
                        && descriptor.span.end.as_deref().is_none_or(|end| key.as_slice() < end)
                };
                let right_owns = destination.owner.is_none() && owns(&pair.right);
                assert_eq!(u8::from(owns(left)) + u8::from(right_owns), 1);
            }
        }
        assert_eq!(source.retired, (!abort).then_some(id));
        assert_eq!(source.fence.is_none(), abort);
    }
}
