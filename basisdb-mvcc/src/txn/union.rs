//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use core::cmp::Ordering;

/// How the next span changes the last span retained in start order.
pub(crate) enum Merge {
    Separate,
    Contained,
    Extend,
}

/// Both comparisons are relative to the retained span's exclusive end.
pub(crate) fn merge(start: Ordering, end: Ordering) -> Merge {
    match start {
        Ordering::Greater => Merge::Separate,
        _ => match end {
            Ordering::Greater => Merge::Extend,
            _ => Merge::Contained,
        },
    }
}
