//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The binder owns meaning. This statement-local budget pays for optional
//! alternatives across all operators, including dependent invocations.

/// A deterministic search budget and counters for one statement.
#[derive(Debug)]
pub struct Planner {
    remaining: usize,
    explored: usize,
    visits: usize,
}

impl Default for Planner {
    fn default() -> Self {
        Self::new(128)
    }
}

impl Planner {
    /// A budget of zero selects the initial executable plan.
    pub fn new(alternatives: usize) -> Self {
        Self { remaining: alternatives, explored: 0, visits: 0 }
    }

    /// Additional alternatives examined, excluding the initial plan.
    pub fn explored(&self) -> usize {
        self.explored
    }

    /// Input row visits made while extending inner join prefixes.
    pub fn visits(&self) -> usize {
        self.visits
    }

    pub(crate) fn charge(&mut self) -> bool {
        if self.remaining == 0 {
            return false;
        }
        self.remaining -= 1;
        self.explored += 1;
        true
    }

    pub(crate) fn visit(&mut self) {
        self.visits += 1;
    }
}

/// One incumbent per goal. Ties preserve the earlier delivery order.
pub(crate) struct Choice<T> {
    pub(crate) plan: T,
    pub(crate) cost: u128,
}

impl<T> Choice<T> {
    pub(crate) fn consider(&mut self, cost: u128, plan: impl FnOnce() -> T) {
        if cost < self.cost {
            *self = Self { plan: plan(), cost };
        }
    }
}
