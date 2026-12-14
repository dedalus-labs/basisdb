//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use egg::{CostFunction, EGraph, Extractor, Id, Language, RecExpr, define_language};
use std::collections::HashMap;

pub(super) type Set = u16;

define_language! {
    #[derive(Copy)]
    pub(super) enum Op {
        Read(Set),
        "join" = Join([Id; 2]),
    }
}

// Each bit denotes a relation occurrence, including a distinct bit for each self-join alias.
struct Search {
    classes: HashMap<Set, Id>,
    remaining: usize,
    joins: usize,
}

impl Search {
    fn visit(&mut self, set: Set, add: &mut impl FnMut(Op, Option<Id>) -> Id) -> Id {
        if let Some(&id) = self.classes.get(&set) {
            return id;
        }
        let best = if set.is_power_of_two() {
            add(Op::Read(set), None)
        } else {
            // The first split needs no search budget, so both children always have a plan.
            let mut left = (set - 1) & set;
            let mut id = self.split(set, left, None, add);
            while self.remaining > 0 {
                left = (left - 1) & set;
                // Pair checks cost the same in either direction.
                if left < (set ^ left) {
                    break;
                }
                self.remaining -= 1;
                id = self.split(set, left, Some(id), add);
            }
            id
        };
        self.classes.insert(set, best);
        best
    }

    fn split(
        &mut self,
        set: Set,
        left: Set,
        previous: Option<Id>,
        add: &mut impl FnMut(Op, Option<Id>) -> Id,
    ) -> Id {
        let a = self.visit(left, add);
        let b = self.visit(set ^ left, add);
        self.joins += 1;
        add(Op::Join([a, b]), previous)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Score {
    checks: u128,
    set: Set,
}

struct Cost<F>(F);

impl<F: Fn(Set) -> u32> CostFunction<Op> for Cost<F> {
    type Cost = Score;

    fn cost<C: FnMut(Id) -> Score>(&mut self, op: &Op, mut child: C) -> Score {
        match *op {
            Op::Read(set) => Score { checks: 0, set },
            Op::Join([a, b]) => {
                let x = child(a);
                let y = child(b);
                let pairs = u128::from(self.0(x.set)) * u128::from(self.0(y.set));
                Score { checks: x.checks + y.checks + pairs, set: x.set | y.set }
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Method {
    Memo,
    Graph,
}

pub(super) struct Answer {
    pub(super) plan: RecExpr<Op>,
    pub(super) estimate: u128,
    pub(super) classes: usize,
    pub(super) joins: usize,
}

pub(super) fn plan(n: usize, fuel: usize, rows: impl Fn(Set) -> u32, method: Method) -> Answer {
    assert!((1..=Set::BITS as usize).contains(&n));
    let all = Set::MAX >> (Set::BITS as usize - n);
    let mut search = Search { classes: HashMap::new(), remaining: fuel, joins: 0 };
    let mut cost = Cost(rows);
    let (score, plan) = match method {
        Method::Graph => {
            let mut graph = EGraph::<Op, ()>::default();
            let root = search.visit(all, &mut |op, previous| {
                let id = graph.add(op);
                if let Some(peer) = previous {
                    graph.union(peer, id);
                }
                id
            });
            graph.rebuild();
            Extractor::new(&graph, cost).find_best(root)
        }
        Method::Memo => {
            // Children are complete before a parent can observe their winner.
            let mut winners: Vec<(Score, Op)> = Vec::new();
            let root = search.visit(all, &mut |op, previous| {
                let score = cost.cost(&op, |id| winners[usize::from(id)].0);
                if let Some(id) = previous {
                    let old = &mut winners[usize::from(id)];
                    if score < old.0 {
                        *old = (score, op);
                    }
                    id
                } else {
                    let id = Id::from(winners.len());
                    winners.push((score, op));
                    id
                }
            });
            let (score, op) = winners[usize::from(root)];
            (score, op.build_recexpr(|id| winners[usize::from(id)].1))
        }
    };
    Answer { plan, estimate: score.checks, classes: search.classes.len(), joins: search.joins }
}
