//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Property tests for transaction branch write-conflict checking.

#![allow(clippy::needless_pass_by_value, clippy::expect_used)]

use std::collections::BTreeSet;
use std::ops::{Bound, RangeBounds};

use basisdb_mvcc::{
    Compare, CompareResult, Conflict, Events, KeyRange, Mutation, Op, Store, Target, Txn, Value,
};
use hegel::TestCase;
use hegel::generators as gs;

const KEYS: u8 = 12;

fn key(index: u8) -> Vec<u8> {
    vec![b'k', index]
}

fn draw_u8(tc: &TestCase, max: u8) -> u8 {
    tc.draw(gs::integers::<u8>().min_value(0).max_value(max))
}

fn draw_range(tc: &TestCase) -> KeyRange {
    let low = key(draw_u8(tc, KEYS));
    let high = key(draw_u8(tc, KEYS));
    match draw_u8(tc, 5) {
        0 => (Bound::Included(low.clone()), Bound::Included(low)),
        1 => (Bound::Included(low), Bound::Excluded(high)),
        2 => (Bound::Excluded(low), Bound::Included(high)),
        3 => (Bound::Excluded(low), Bound::Excluded(high)),
        4 => (Bound::Included(low), Bound::Unbounded),
        _ => (Bound::Unbounded, Bound::Excluded(high)),
    }
}

fn draw_op(tc: &TestCase) -> Op {
    let k = key(draw_u8(tc, KEYS - 1));
    match draw_u8(tc, 4) {
        0 => Op::Put { key: k, value: Value::Bytes(vec![draw_u8(tc, 7)]) },
        1 => {
            let mutation = [Mutation::Add, Mutation::Max, Mutation::Min, Mutation::AppendIfFits]
                [usize::from(draw_u8(tc, 3))];
            Op::Atomic { key: k, mutation, param: vec![1, 0] }
        }
        2 => Op::DeleteRange { keys: draw_range(tc) },
        _ => Op::Range { keys: draw_range(tc), limit: 4 },
    }
}

/// Independent quadratic oracle for a branch's duplicate-key rule: any key written by
/// two puts or atomics, or both written and covered by a delete range, is refused.
fn expected_conflict(ops: &[Op]) -> Option<Vec<u8>> {
    let mut written = BTreeSet::new();
    for op in ops {
        let (Op::Put { key, .. } | Op::Atomic { key, .. }) = op else { continue };
        let deleted =
            ops.iter().any(|other| matches!(other, Op::DeleteRange { keys } if keys.contains(key)));
        if deleted || !written.insert(key.clone()) {
            return Some(key.clone());
        }
    }
    None
}

/// Invariant: `Store::apply` refuses a transaction with `Conflict::DuplicateKey` if and
/// only if either branch writes a key twice or both writes and deletes it, even when the
/// conflicting branch is not the one compares choose, and a refusal leaves the store
/// unchanged. Witness: Hegel draws arbitrary success and failure branches of puts,
/// atomics, delete ranges with every bound kind, and range reads, and checks each apply
/// against an independent quadratic oracle.
#[hegel::test]
fn branch_write_check_matches_reference(tc: TestCase) {
    let store = Store::new();
    let seed = Txn {
        compares: Vec::new(),
        success: vec![Op::Put { key: key(0), value: Value::Bytes(vec![1, 0]) }],
        failure: Vec::new(),
    };
    store.apply(1, seed, Events::Skip).expect("seed put applies");

    let success_len = usize::from(draw_u8(&tc, 10));
    let failure_len = usize::from(draw_u8(&tc, 10));
    let success: Vec<Op> = (0..success_len).map(|_| draw_op(&tc)).collect();
    let failure: Vec<Op> = (0..failure_len).map(|_| draw_op(&tc)).collect();
    // Flip between taking the success branch and taking the failure branch.
    let take_success = tc.draw(gs::booleans());
    let compare = Compare {
        keys: (Bound::Included(key(0)), Bound::Included(key(0))),
        target: Target::Version(if take_success { 1 } else { 99 }),
        result: CompareResult::Equal,
    };
    let expected = expected_conflict(&success).or_else(|| expected_conflict(&failure));
    let before_bytes = store.bytes();
    let all: KeyRange = (Bound::Unbounded, Bound::Unbounded);
    let before_page = store.scan(&all, 1, usize::MAX).expect("seed scans");

    let txn = Txn { compares: vec![compare], success, failure };
    let actual = store.apply(2, txn, Events::Skip);
    if let Some(dup) = expected {
        assert_eq!(actual, Err(Conflict::DuplicateKey { key: dup }));
        assert_eq!(store.applied(), 1, "refused apply advanced version");
        assert_eq!(store.bytes(), before_bytes, "refused apply changed byte count");
        assert_eq!(store.scan(&all, 1, usize::MAX).expect("scans"), before_page);
    } else {
        assert!(actual.is_ok(), "conflict-free branch was refused: {actual:?}");
        assert_eq!(store.applied(), 2);
    }
}

/// Invariant: a 1,024-op branch of distinct keys with non-overlapping delete ranges
/// applies cleanly, while injecting one duplicate write or one covering delete range at
/// any position is refused with `Conflict::DuplicateKey`. Witness: Hegel draws the
/// conflict mode and positions within a full-size branch.
#[hegel::test]
fn large_branch_conflict_detection_is_exact(tc: TestCase) {
    let store = Store::new();
    let count = tc.draw(gs::integers::<usize>().min_value(64).max_value(1024));
    let mode = draw_u8(&tc, 3);
    let mut ops: Vec<Op> = (0..count)
        .map(|i| {
            let k = format!("k/{i:04}").into_bytes();
            if i % 5 == 0 {
                Op::Atomic { key: k, mutation: Mutation::Add, param: vec![1, 0] }
            } else {
                Op::Put { key: k, value: Value::Bytes(vec![1]) }
            }
        })
        .collect();
    // Always add a non-overlapping delete range so the delete list is non-empty.
    ops.push(Op::DeleteRange {
        keys: (Bound::Included(b"z/0000".to_vec()), Bound::Excluded(b"z/9999".to_vec())),
    });

    let victim = tc.draw(gs::integers::<usize>().min_value(0).max_value(count - 1));
    let victim_key = format!("k/{victim:04}").into_bytes();
    let expected = match mode {
        0 => None,
        1 => {
            ops.push(Op::Put { key: victim_key.clone(), value: Value::Bytes(vec![2]) });
            Some(victim_key)
        }
        2 => {
            ops.push(Op::Atomic {
                key: victim_key.clone(),
                mutation: Mutation::Max,
                param: vec![3, 0],
            });
            Some(victim_key)
        }
        _ => {
            ops.push(Op::DeleteRange {
                keys: (Bound::Included(victim_key.clone()), Bound::Included(victim_key.clone())),
            });
            Some(victim_key)
        }
    };

    let txn = Txn { compares: Vec::new(), success: ops, failure: Vec::new() };
    let actual = store.apply(1, txn, Events::Skip);
    if let Some(dup) = expected {
        assert_eq!(actual, Err(Conflict::DuplicateKey { key: dup }));
    } else {
        assert!(actual.is_ok(), "unique 1024-op branch was refused: {actual:?}");
    }
}

/// Exercise the Rust adapter around the verified merge decision. The
/// standard range predicate is independent of cut ordering and binary search.
#[test]
fn delete_index_matches_raw_bounds() {
    let keys: &[&[u8]] = &[b"", b"\0", b"a", b"a\0", b"a\0\0", b"b", b"\xff", b"\xff\0"];
    let mut bounds = vec![Bound::Unbounded];
    for key in keys {
        bounds.extend([Bound::Included(key.to_vec()), Bound::Excluded(key.to_vec())]);
    }
    let spans: Vec<_> = bounds
        .iter()
        .flat_map(|start| bounds.iter().map(move |end| (start.clone(), end.clone())))
        .collect();
    for a in &spans {
        for b in &spans {
            let mut ops = [
                Op::DeleteRange { keys: a.clone() },
                Op::DeleteRange { keys: b.clone() },
                Op::Put { key: Vec::new(), value: Value::Null },
            ];
            for key in keys {
                let key = key.to_vec();
                ops[2] = Op::Put { key: key.clone(), value: Value::Null };
                let expected = if a.contains(&key) || b.contains(&key) {
                    Err(Conflict::DuplicateKey { key })
                } else {
                    Ok(())
                };
                assert_eq!(basisdb_mvcc::txn::check_writes(&ops), expected, "{ops:?}");
            }
        }
    }
}

/// Only the conflict index may merge deletes. Each operation reports the
/// rows still visible when its turn arrives, even in reverse key order.
#[test]
fn overlapping_deletes_keep_individual_counts() -> Result<(), Conflict> {
    use basisdb_mvcc::Response::DeleteRange;
    let store = Store::new();
    let success = (0..5).map(|i| Op::Put { key: key(i), value: Value::Null }).collect();
    store.apply(1, Txn { success, ..Txn::default() }, Events::Skip)?;

    let delete =
        |lo, hi| Op::DeleteRange { keys: (Bound::Included(key(lo)), Bound::Excluded(key(hi))) };
    let success = vec![delete(2, 5), delete(0, 4), delete(1, 3)];
    let applied = store.apply(2, Txn { success, ..Txn::default() }, Events::Collect)?;
    assert_eq!(applied.responses, [3, 2, 0].map(|deleted| DeleteRange { deleted }));
    assert_eq!(applied.events.len(), 5);
    Ok(())
}

/// A shorter nested delete cannot shorten an earlier delete. Even with
/// overlapping bounds, conflicts are reported in the original write order.
#[test]
fn nested_deletes_keep_the_longest_covering_span() {
    use std::ops::Bound::{Excluded, Included, Unbounded};
    let put = |key: &[u8]| Op::Put { key: key.to_vec(), value: Value::Null };
    let mut ops = vec![
        Op::DeleteRange { keys: (Unbounded, Excluded(b"a".to_vec())) },
        Op::DeleteRange { keys: (Excluded(b"a".to_vec()), Included(b"y".to_vec())) },
        Op::DeleteRange { keys: (Included(b"b".to_vec()), Excluded(b"c".to_vec())) },
        Op::DeleteRange { keys: (Excluded(b"z".to_vec()), Unbounded) },
        put(b"a"),
        put(b"z"),
    ];
    assert_eq!(basisdb_mvcc::txn::check_writes(&ops), Ok(()));
    ops.extend([put(b"y"), put(b"a\0"), put(b"z\0")]);
    assert_eq!(
        basisdb_mvcc::txn::check_writes(&ops),
        Err(Conflict::DuplicateKey { key: b"y".to_vec() })
    );
}

/// Packing keeps every predicate, including contradictions. The order of
/// operations is observable, while the order of the checks is immaterial.
#[hegel::test]
fn packed_writes_preserve_predicates_and_edit_order(tc: TestCase) {
    use Bound::Included;
    use basisdb_mvcc::txn::WriteSet;
    let point = |k: u8| (Included(key(k)), Included(key(k)));
    let guard = |k: u8, revision| Compare {
        keys: point(k),
        target: Target::Mod(revision),
        result: CompareResult::Equal,
    };
    let mut checks = vec![guard(1, 9), guard(1, 0), guard(2, 0), guard(3, 1)];
    let mut edits =
        vec![Op::DeleteRange { keys: point(2) }, Op::Put { key: key(1), value: Value::Null }];
    for _ in 0..draw_u8(&tc, 24) {
        let k = draw_u8(&tc, KEYS);
        let mut check = guard(k, u64::from(draw_u8(&tc, 3)));
        match draw_u8(&tc, 4) {
            0 => check.keys = draw_range(&tc),
            1 => check.result = CompareResult::Less,
            2 => check.target = Target::Create(7),
            _ => {}
        }
        checks.push(check);
        edits.push(draw_op(&tc));
    }
    let txn = WriteSet::new(checks.clone(), edits.clone()).into_txn();
    assert_eq!(txn.success, edits);
    assert_eq!(txn.failure, Vec::<Op>::new());
    for check in txn.compares {
        let i = checks.iter().position(|other| *other == check).expect("original predicate");
        checks.swap_remove(i);
    }
    assert_eq!(checks, Vec::<Compare>::new());
}
