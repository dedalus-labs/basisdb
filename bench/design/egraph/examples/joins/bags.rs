//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Each slot is one bound equality variable, in a fixed output order.

use std::collections::{BTreeMap, BTreeSet};

use egg::{Id, RecExpr};

use super::search::{Op, Set};

type Cell = Option<i32>;
type Row = [Cell; 4];

#[derive(Debug, Eq, PartialEq, Clone)]
pub(super) struct Bag {
    columns: [bool; 4],
    pub(super) rows: Vec<Row>,
}

impl Bag {
    pub(super) fn new([a, b]: [usize; 2], pairs: impl IntoIterator<Item = [Cell; 2]>) -> Self {
        assert_ne!(a, b);
        let mut columns = [false; 4];
        columns[a] = true;
        columns[b] = true;
        let mut rows = Vec::new();
        for [x, y] in pairs {
            let mut row = [None; 4];
            row[a] = x;
            row[b] = y;
            rows.push(row);
        }
        Self { columns, rows }
    }

    // An absent slot imposes no condition, but a shared NULL never matches.
    fn join(&self, other: &Self) -> Self {
        let mut rows = Vec::new();
        for a in &self.rows {
            for b in &other.rows {
                let matches = (0..4).all(|i| {
                    !self.columns[i] || !other.columns[i] || (a[i].is_some() && a[i] == b[i])
                });
                if matches {
                    rows.push(std::array::from_fn(|i| a[i].or(b[i])));
                }
            }
        }
        let columns = std::array::from_fn(|i| self.columns[i] || other.columns[i]);
        Self { columns, rows }
    }
}

/// Execute the extracted plan without access to the estimates used to choose it.
pub(super) fn execute(tables: &[Bag], plan: &RecExpr<Op>) -> (Bag, u128) {
    fn eval(tables: &[Bag], plan: &RecExpr<Op>, id: Id) -> (Bag, u128) {
        match plan[id] {
            Op::Read(bit) => (tables[bit.trailing_zeros() as usize].clone(), 0),
            Op::Join([a, b]) => {
                let (left, x) = eval(tables, plan, a);
                let (right, y) = eval(tables, plan, b);
                let checks = left.rows.len() as u128 * right.rows.len() as u128;
                (left.join(&right), x + y + checks)
            }
        }
    }
    let (mut bag, checks) = eval(tables, plan, plan.root());
    bag.rows.sort_unstable();
    (bag, checks)
}

/// Tiny fixtures can supply perfect cardinalities for a controlled experiment.
pub(super) fn measure(tables: &[Bag]) -> Vec<u32> {
    let mut counts = vec![0; 1 << tables.len()];
    for (set, count) in counts.iter_mut().enumerate().skip(1) {
        let mut members =
            tables.iter().enumerate().filter(|(i, _)| (set & (1 << i)) != 0).map(|(_, t)| t);
        let first = members.next().expect("nonempty set of inputs");
        let result = members.fold(first.clone(), |bag, t| bag.join(t));
        *count = result.rows.len().try_into().expect("small fixture");
    }
    counts
}

/// Estimate an upper bound from base inputs alone, counting NULL in the domain.
pub(super) fn summarize(tables: &[Bag]) -> impl Fn(Set) -> u32 {
    let summaries: Vec<_> = tables
        .iter()
        .map(|t| {
            let mut frequencies = BTreeMap::new();
            for row in &t.rows {
                *frequencies.entry(row).or_insert(0_u32) += 1;
            }
            let copies = frequencies.into_values().max().unwrap_or(0);
            let widths = std::array::from_fn::<_, 4, _>(|i| {
                t.columns[i].then(|| {
                    u32::try_from(t.rows.iter().map(|r| r[i]).collect::<BTreeSet<_>>().len())
                        .expect("small fixture")
                })
            });
            (widths, copies, u32::try_from(t.rows.len()).expect("small fixture"))
        })
        .collect();
    move |set: Set| {
        if set.is_power_of_two() {
            return summaries[set.trailing_zeros() as usize].2;
        }
        let mut widths = [None; 4];
        let mut copies = 1u32;
        for (i, (columns, peak, _)) in summaries.iter().enumerate() {
            if set & (1 << i) != 0 {
                copies = copies.checked_mul(*peak).expect("small fixture");
                for (slot, width) in widths.iter_mut().zip(columns) {
                    if let Some(n) = width {
                        *slot = Some((*slot).map_or(*n, |old: u32| old.min(*n)));
                    }
                }
            }
        }
        widths.into_iter().flatten().try_fold(copies, u32::checked_mul).expect("small fixture")
    }
}
