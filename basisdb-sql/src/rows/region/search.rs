//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A prefix denotes a set of input occurrences. Costs can distinguish
//! different orders of that set, but cannot introduce a new occurrence.

use crate::planner::{Choice, Planner};
use std::collections::HashMap;

#[derive(Clone, Copy)]
pub(super) struct Link {
    pub parent: usize,
    pub slot: usize,
    pub local: usize,
    pub fanout: usize,
}

pub(super) struct Input {
    pub rows: usize,
    pub links: Vec<Link>,
}

#[derive(Clone, Copy)]
pub(super) struct Step {
    pub input: usize,
    pub key: Option<Link>,
}

#[derive(Clone, Copy)]
struct Prefix {
    bound: u128,
    work: u128,
}

impl Prefix {
    fn options(self, inputs: &[Input], used: &[bool]) -> Vec<(Step, Self)> {
        let mut options = Vec::with_capacity(inputs.len());
        for (input, source) in inputs.iter().enumerate() {
            if used[input] {
                continue;
            }
            let key =
                source.links.iter().filter(|k| used[k.parent]).min_by_key(|k| k.fanout).copied();
            // Cost saturation only ties estimates. It never truncates a row count.
            let fanout = key.map_or(source.rows, |k| k.fanout);
            let bound = self.bound.saturating_mul(fanout as u128);
            let work = self.work.saturating_add(bound);
            options.push((Step { input, key }, Self { bound, work }));
        }
        options.sort_unstable_by_key(|(step, p)| (step.key.is_none(), p.bound, step.input));
        options
    }
}

struct Search<'a> {
    planner: &'a mut Planner,
    inputs: &'a [Input],
    best: Choice<Vec<Step>>,
    // Prefix cardinality bounds depend on order, so work alone cannot dominate.
    memo: HashMap<Vec<bool>, Vec<(u128, u128)>>,
}

impl Search<'_> {
    fn explore(&mut self, prefix: Prefix, path: &mut Vec<Step>, used: &mut [bool]) {
        if path.len() == self.inputs.len() {
            self.best.consider(prefix.work, || path.clone());
            return;
        }
        if prefix.work >= self.best.cost {
            return;
        }
        let seen = self.memo.entry(used.to_vec()).or_default();
        if seen.iter().any(|&(cost, rows)| cost <= prefix.work && rows <= prefix.bound) {
            return;
        }
        seen.retain(|&(cost, rows)| cost < prefix.work || rows < prefix.bound);
        seen.push((prefix.work, prefix.bound));
        for (step, next) in prefix.options(self.inputs, used) {
            if !self.planner.charge() {
                break;
            }
            used[step.input] = true;
            path.push(step);
            self.explore(next, path, used);
            path.pop();
            used[step.input] = false;
        }
    }
}

pub(super) fn choose(planner: &mut Planner, inputs: &[Input]) -> Vec<Step> {
    let mut used = vec![false; inputs.len()];
    let start = Prefix { bound: 1, work: 0 };
    let mut prefix = start;
    let mut plan = Vec::with_capacity(inputs.len());
    // The deterministic connected order is complete before any speculative work.
    while let Some((step, next)) = prefix.options(inputs, &used).into_iter().next() {
        used[step.input] = true;
        plan.push(step);
        prefix = next;
    }
    let mut search =
        Search { planner, inputs, best: Choice { plan, cost: prefix.work }, memo: HashMap::new() };
    used.fill(false);
    search.explore(start, &mut Vec::with_capacity(inputs.len()), &mut used);
    search.best.plan
}
