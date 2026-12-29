//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::process::Command;

use egg::{Id, Language, RecExpr};

use super::bags::{Bag, execute, measure, summarize};
use super::fixture;
use super::search::{Method, Op, Set, plan};

/// Exhaust all directed binary trees independently, including mirror images.
fn enumerate(set: Set) -> Vec<RecExpr<Op>> {
    if set.is_power_of_two() {
        return vec![RecExpr::from(vec![Op::Read(set)])];
    }
    let mut trees = Vec::new();
    for left in 1..set {
        if left & set != left {
            continue;
        }
        for a in enumerate(left) {
            for b in enumerate(set - left) {
                let join = Op::Join([Id::from(0), Id::from(1)]);
                trees.push(join.join_recexprs(|id| [&a, &b][usize::from(id)]));
            }
        }
    }
    trees
}

/// The cycle has duplicate output rows and no single best first input.
#[test]
fn invariant_full_search_minimizes_pair_checks() {
    let tables = fixture();
    let counts = measure(&tables);
    let trees = enumerate(15);
    assert_eq!(trees.len(), 120);
    let expected = vec![[Some(1), Some(2), Some(3), Some(0)]; 2];
    let minimum = trees
        .iter()
        .map(|tree| {
            let (bag, work) = execute(&tables, tree);
            assert_eq!(bag.rows, expected);
            work
        })
        .min()
        .expect("nonempty search");
    for method in [Method::Memo, Method::Graph] {
        let mut checks = Vec::new();
        for fuel in 0..=14 {
            let result = plan(4, fuel, |s| counts[usize::from(s)], method);
            let (bag, actual) = execute(&tables, &result.plan);
            assert_eq!(bag.rows, expected);
            assert_eq!(actual, result.estimate);
            checks.push(actual);
        }
        assert!(checks.is_sorted_by(|a, b| a >= b));
        assert_eq!(checks[14], minimum);
        let bounded = plan(4, usize::MAX, summarize(&tables), method);
        assert_eq!(execute(&tables, &bounded.plan).1, minimum);
        assert!(minimum < checks[0]);
        // A search can leave a plateau after several unhelpful choices.
        assert!(checks.windows(3).any(|w| w[0] == w[1] && w[1] > w[2]));
    }
}

/// Ten unordered input bags of size zero through two over NULL, zero and one.
fn inputs() -> Vec<Vec<Option<i32>>> {
    let mut inputs = vec![Vec::new()];
    let keys = [None, Some(0), Some(1)];
    for (i, a) in keys.iter().enumerate() {
        inputs.push(vec![*a]);
        for b in &keys[i..] {
            inputs.push(vec![*a, *b]);
        }
    }
    inputs
}

/// Preserve a nullable payload while rejecting NULL equality on the shared key.
fn triples() -> Vec<[Bag; 3]> {
    let variants = inputs();
    (0..1000)
        .map(|n| {
            std::array::from_fn(|i| {
                let keys = &variants[(n / 10usize.pow(i as u32)) % 10];
                Bag::new([0, i + 1], keys.iter().map(|&key| [key, None]))
            })
        })
        .collect()
}

/// Check each stopping point with exact, useless, extreme and stale estimates.
#[test]
fn invariant_every_budget_preserves_the_bag() {
    for tables in triples() {
        let mut expected = Vec::new();
        for key in [Some(0), Some(1)] {
            let copies =
                tables.iter().map(|t| t.rows.iter().filter(|r| r[0] == key).count()).product();
            expected.extend(std::iter::repeat_n([key, None, None, None], copies));
        }
        let counts = measure(&tables);
        let exact = |s| counts[usize::from(s)];
        let bound = summarize(&tables);
        for (set, &count) in counts.iter().enumerate().skip(1) {
            assert!(bound(set as Set) >= count);
        }
        let estimates: [&dyn Fn(Set) -> u32; 5] =
            [&exact, &bound, &|_| 0, &|_| u32::MAX, &|s| u32::from(s % 3)];
        for rows in estimates {
            for fuel in 0..=2 {
                let memo = plan(3, fuel, rows, Method::Memo);
                let graph = plan(3, fuel, rows, Method::Graph);
                assert_eq!(memo.estimate, graph.estimate);
                for result in [memo, graph] {
                    assert_eq!(execute(&tables, &result.plan).0.rows, expected);
                }
            }
        }
    }
}

/// The budget may limit search, but each alias must occur exactly once.
#[test]
fn invariant_even_a_cold_plan_covers_every_input() {
    for n in 1..=16 {
        for fuel in [0, 1, 2, 7, 21] {
            for method in [Method::Memo, Method::Graph] {
                let answer = plan(n, fuel, |s| u32::from(s), method);
                let mut leaves: Vec<_> = answer
                    .plan
                    .as_ref()
                    .iter()
                    .filter_map(|node| match node {
                        Op::Read(bit) => Some(*bit),
                        Op::Join(_) => None,
                    })
                    .collect();
                leaves.sort_unstable();
                assert_eq!(leaves, (0..n).map(|i| 1 << i).collect::<Vec<_>>());
                assert_eq!(answer.plan.as_ref().len(), 2 * n - 1);
                assert!(answer.joins - (answer.classes - n) <= fuel);
                if fuel == 0 {
                    assert_eq!(answer.joins, n - 1);
                }
            }
        }
    }
}

/// Ask a separate SQL implementation to evaluate all 1,000 triples in one query.
#[test]
#[ignore = "requires psql connected to a disposable PostgreSQL database"]
fn invariant_duplicate_counts_agree_with_postgres() {
    let values = inputs()
        .into_iter()
        .enumerate()
        .flat_map(|(i, keys)| {
            keys.into_iter()
                .map(move |v| format!("({i},{})", v.map_or("NULL".into(), |x| x.to_string())))
        })
        .collect::<Vec<_>>()
        .join(",");
    let query = format!(
        "WITH t(i,k) AS (VALUES {values})
        SELECT a.i + 10*b.i + 100*c.i, a.k FROM t a
        JOIN t b ON a.k=b.k JOIN t c ON b.k=c.k ORDER BY 1,2"
    );
    let out = Command::new("psql")
        .args(["-XqAt", "-v", "ON_ERROR_STOP=1", "-c", &query])
        .output()
        .expect("run psql");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let mut seen = String::new();
    for (i, tables) in triples().iter().enumerate() {
        let result = plan(3, i % 3, |s| u32::from(s), Method::Memo);
        for row in execute(tables, &result.plan).0.rows {
            seen.push_str(&format!("{}|{}\n", i, row[0].expect("non-null join key")));
        }
    }
    assert_eq!(seen.as_bytes(), out.stdout);
}
