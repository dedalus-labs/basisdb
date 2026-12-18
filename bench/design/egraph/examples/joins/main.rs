//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! One equivalence class per set of input occurrences in a pure inner join.

mod bags;
mod search;
#[cfg(test)]
mod tests;

use std::hint::black_box;

use bags::Bag;
use quanta::Instant;
use search::{Method, Set, plan};

fn fixture() -> Vec<Bag> {
    let many = (1..=32).map(|n| [Some(n), Some(0)]);
    vec![
        Bag::new([0, 1], [[Some(1), Some(2)], [Some(1), Some(2)], [None, Some(2)]]),
        Bag::new([1, 2], [[Some(2), Some(3)], [Some(2), None], [Some(4), Some(5)]]),
        Bag::new([2, 3], many.clone()),
        Bag::new([0, 3], many),
    ]
}

fn main() {
    let tables = fixture();
    let counts = bags::measure(&tables);
    let exact = |s| counts[usize::from(s)];
    // The smallest input size is cheap to observe but can miss fan-out.
    let smallest = |set: Set| {
        tables
            .iter()
            .enumerate()
            .filter(|(i, _)| set & (1 << i) != 0)
            .map(|(_, t)| u32::try_from(t.rows.len()).expect("small fixture"))
            .min()
            .expect("nonempty set of inputs")
    };
    let bound = bags::summarize(&tables);
    let mut baseline = None;
    let profiles: [(&str, &dyn Fn(Set) -> u32); 4] =
        [("bound", &bound), ("perfect", &exact), ("smallest", &smallest), ("flat", &|_| 1)];
    println!("profile\textra\tjoins\testimate\tchecks\trows\tplan");
    for (name, rows) in profiles {
        for fuel in 0..=14 {
            let result = plan(tables.len(), fuel, rows, Method::Memo);
            let other = plan(tables.len(), fuel, rows, Method::Graph);
            assert_eq!(result.estimate, other.estimate);
            let (bag, actual) = bags::execute(&tables, &result.plan);
            let (check, _) = bags::execute(&tables, &other.plan);
            assert_eq!(baseline.get_or_insert_with(|| bag.clone()), &bag);
            assert_eq!(check, bag);
            println!(
                "{name}\t{fuel}\t{}\t{}\t{actual}\t{}\t{}",
                result.joins,
                result.estimate,
                bag.rows.len(),
                result.plan
            );
        }
    }

    println!("\nmethod\tinputs\tclasses\tjoins\testimate\tmedian_ns");
    for n in [4, 6, 8, 10] {
        let rows = |s: Set| 1 + (u32::from(s) * 7919 % 1000);
        let mut estimate = None;
        for method in [Method::Memo, Method::Graph] {
            let search = || plan(n, usize::MAX, rows, method);
            let result = search();
            assert_eq!(*estimate.get_or_insert(result.estimate), result.estimate);
            let mut samples = Vec::new();
            for _ in 0..21 {
                let start = Instant::now();
                black_box(search());
                samples.push(start.elapsed());
            }
            samples.sort_unstable();
            println!(
                "{method:?}\t{n}\t{}\t{}\t{}\t{}",
                result.classes,
                result.joins,
                result.estimate,
                samples[10].as_nanos()
            );
        }
    }
}
