//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Invariant: no flush grouping, compaction grouping or watermark changes a
//! read at or above the watermark (`spec/01-mvcc.md`, Folding is invisible,
//! Range deletes and No resurrection).
//!
//! Witness: Hegel draws a history over a few keys, applies it to the engine
//! and the in-memory store, flushes at random points, then merges random
//! windows of runs at random watermarks. Every get, scan and event at or
//! above the watermark must equal sequential application in the store,
//! version counts and create revisions included. One history is deltas of
//! mixed mutations and widths, often appends onto a value near the size
//! limit, so an append can stop fitting and a fold without its base in the
//! window must keep sequential semantics. The other is puts under wide,
//! overlapping range deletes, so fragments cut, tombstones hide whole runs
//! and windows hold a tombstone's own run or only the runs below it.

#![allow(clippy::needless_pass_by_value, clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::ops::Bound;
use std::sync::Arc;

use basisdb_mvcc::{
    Compare, CompareResult, Conflict, Events, KeyRange, MAX_VALUE_BYTES, Mutation, Op, Store,
    Target, Txn, Value, Version, VersionError,
};
use basisdb_storage::{Engine, EngineOptions, Error, Snapshots, Span};
use common::draw::index;
use hegel::TestCase;
use hegel::generators as gs;
use object_store::memory::InMemory;
use object_store::path::Path;

const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];

fn all() -> KeyRange {
    (Bound::Unbounded, Bound::Unbounded)
}

fn key(tc: &TestCase) -> Vec<u8> {
    KEYS[index(tc, KEYS.len() - 1)].to_vec()
}

/// Mostly appends of one width per history onto a value at most two
/// widths under the limit, where sequential appends and one folded append
/// disagree about fitting.
fn delta(tc: &TestCase, width: usize) -> Op {
    let key = KEYS[0].to_vec();
    match index(tc, 9) {
        0 => Op::Put { key, value: Value::Bytes(vec![7; MAX_VALUE_BYTES - index(tc, 2 * width)]) },
        1 => Op::Put { key, value: Value::Bytes(vec![1; index(tc, 2)]) },
        2 => Op::DeleteRange { keys: (Bound::Included(key.clone()), Bound::Included(key)) },
        _ => {
            let mutations = [
                Mutation::AppendIfFits,
                Mutation::AppendIfFits,
                Mutation::AppendIfFits,
                Mutation::AppendIfFits,
                Mutation::Add,
                Mutation::Max,
                Mutation::Min,
            ];
            let param = (0..width).map(|_| tc.draw(gs::integers::<u8>())).collect();
            Op::Atomic { key, mutation: mutations[index(tc, 6)], param }
        }
    }
}

fn range_delete(tc: &TestCase) -> Op {
    match index(tc, 3) {
        0 | 1 => Op::Put {
            key: key(tc),
            value: Value::Int(tc.draw(gs::integers::<i64>().min_value(0).max_value(3))),
        },
        2 => Op::DeleteRange { keys: (Bound::Included(key(tc)), Bound::Excluded(key(tc))) },
        _ => Op::DeleteRange { keys: all() },
    }
}

async fn check(engine: &Engine, reference: &Store, watermark: Version, writes: Version) {
    let reader = engine.reader();
    for at in watermark..=writes {
        for key in KEYS {
            assert_eq!(
                reader.get(key, at).await.unwrap(),
                reference.get(key, at).unwrap(),
                "get {key:?} at {at}"
            );
        }
        let expected = reference.scan(&all(), at, usize::MAX).unwrap();
        assert_eq!(
            reader.scan(&Span::all(), at, usize::MAX).await.unwrap(),
            expected,
            "scan at {at}"
        );
    }
    let expected = Snapshots::events(reference, &all(), watermark + 1..=writes).await.unwrap();
    assert_eq!(
        reader.events(&Span::all(), watermark + 1..=writes).await.unwrap(),
        expected,
        "events"
    );
}

fn engine_options() -> EngineOptions {
    EngineOptions { block_bytes: 64, cache_bytes: 1 << 20 }
}

/// Apply `op`'s writes at `versions` to both, flushing at random points.
async fn apply(
    tc: &TestCase,
    engine: &mut Engine,
    reference: &Store,
    versions: std::ops::RangeInclusive<Version>,
    op: impl Fn(&TestCase) -> Op,
) {
    for version in versions {
        let txn = Txn { success: vec![op(tc)], ..Txn::default() };
        let expected = reference.apply(version, txn.clone(), Events::Collect).unwrap();
        assert_eq!(
            engine.apply(version, txn, Events::Collect).await.unwrap(),
            expected,
            "apply at {version}"
        );
        if index(tc, 1) == 0 {
            engine.flush(version).await.unwrap();
        }
    }
}

/// Merge random windows at random watermarks, checking every read after
/// each. With `spare_oldest`, a window never holds the oldest run, so the
/// window lacks the base the oldest run holds.
async fn compact(
    tc: &TestCase,
    engine: &mut Engine,
    reference: &Store,
    writes: Version,
    spare_oldest: bool,
) {
    let mut watermark = 0;
    for _ in 0..=index(tc, 3) {
        watermark = common::draw::version(tc, watermark, writes);
        reference.compact(watermark).unwrap();
        engine.compact(watermark).unwrap();
        let runs = engine.manifest().runs.len();
        let eligible = if spare_oldest && runs > 1 { runs - 1 } else { runs };
        // A compaction can leave no run when every version it held is gone.
        if eligible > 0 {
            let start = index(tc, eligible - 1);
            engine.compact_runs(start..start + 1 + index(tc, eligible - start - 1)).await.unwrap();
        }
        check(engine, reference, watermark, writes).await;
    }
}

async fn open() -> Engine {
    Engine::open(Arc::new(InMemory::new()), Path::from("replica"), engine_options()).await.unwrap()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
}

/// Physical tombstones count only where they removed a live key, even after a merge.
#[tokio::test]
async fn validate_history_across_range_deletes() -> Result<(), Box<dyn std::error::Error>> {
    use Bound::{Excluded, Included};

    let dir = tempfile::tempdir()?;
    let disk = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path())?);
    let mut engine = Engine::open(disk.clone(), "replica".into(), engine_options()).await?;
    let store = Store::new();
    let point = |key: u8| (Included(vec![key]), Included(vec![key]));
    let put = |key: u8| Op::Put { key: vec![key], value: Value::Null };
    let span = (Included(vec![b'a']), Excluded(vec![b'c']));
    for (revision, success) in [
        (1, vec![put(b'b'), put(b'c')]),
        (2, vec![Op::DeleteRange { keys: span.clone() }]),
        (3, vec![Op::DeleteRange { keys: span.clone() }]),
        (4, vec![put(b'd')]),
        (5, vec![Op::DeleteRange { keys: point(b'd') }]),
        (6, vec![Op::DeleteRange { keys: point(b'd') }]),
    ] {
        let txn = Txn { success, ..Txn::default() };
        store.apply(revision, txn.clone(), Events::Skip)?;
        if matches!(revision, 2 | 3) {
            engine.apply_range_tombstone(revision, Span::of(&span))?;
        } else {
            engine.apply(revision, txn, Events::Skip).await?;
        }
        engine.flush(revision).await?;
    }
    store.compact(1)?;
    engine.compact(1)?;
    engine.compact_runs(0..engine.manifest().runs.len()).await?;
    drop(engine);
    let mut engine = Engine::open(disk, "replica".into(), engine_options()).await?;
    let unchanged = Compare::unchanged_since;
    let absent =
        Compare { keys: point(b'b'), target: Target::Mod(0), result: CompareResult::Equal };
    for (compare, expected) in [
        (unchanged(point(b'a'), 1), true),
        (unchanged(point(b'b'), 1), false),
        (unchanged(span, 2), true),
        (unchanged((Excluded(vec![b'b']), Excluded(vec![b'd'])), 1), true),
        (unchanged(point(b'd'), 3), false),
        (unchanged(point(b'd'), 4), false),
        (unchanged(point(b'd'), 5), true),
        (absent, true),
    ] {
        let version = store.applied() + 1;
        let txn = Txn { compares: vec![compare], ..Txn::default() };
        let outcome = store.apply(version, txn.clone(), Events::Skip)?;
        assert_eq!(outcome.succeeded, expected, "{txn:?}");
        assert_eq!(engine.apply(version, txn, Events::Skip).await?, outcome);
    }

    // A previous compare miss cannot turn a refusal into a failure-branch write.
    let before = store.applied();
    let txn = Txn {
        compares: vec![unchanged(point(b'b'), 1), unchanged(all(), 0)],
        success: vec![put(b's')],
        failure: vec![put(b'f')],
    };
    let error = Conflict::History(VersionError::Compacted { requested: 0, watermark: 1 });
    assert_eq!(store.apply(before + 1, txn.clone(), Events::Skip), Err(error.clone()));
    assert!(
        matches!(engine.apply(before + 1, txn, Events::Skip).await, Err(Error::Conflict(e)) if e == error)
    );
    assert_eq!((store.applied(), engine.applied()), (before, before));
    Ok(())
}

/// A watermark raised after a transaction cannot invalidate its replay from an older run.
#[tokio::test]
async fn replay_history_before_later_compaction() -> Result<(), Error> {
    let disk = Arc::new(InMemory::new());
    let open = || Engine::open(disk.clone(), "replica".into(), engine_options());
    let mut engine = open().await?;
    let put = |key: u8| Op::Put { key: vec![key], value: Value::Null };
    engine.apply(1, Txn { success: vec![put(b'a')], ..Txn::default() }, Events::Skip).await?;
    let txn = Txn {
        compares: vec![Compare::unchanged_since(
            (Bound::Included(vec![b'b']), Bound::Unbounded),
            0,
        )],
        success: vec![put(b'b')],
        failure: vec![],
    };
    let expected = engine.apply(2, txn.clone(), Events::Collect).await?;
    assert!(expected.succeeded);
    engine.compact(1)?;
    engine.flush(1).await?;
    engine.compact_runs(0..1).await?;
    drop(engine);
    let mut recovered = open().await?;
    assert_eq!(recovered.apply(2, txn, Events::Collect).await?, expected);
    Ok(())
}

/// A raise before the flush point must still refuse a stale compare on replay.
#[tokio::test]
async fn replay_history_after_earlier_compaction() -> Result<(), Error> {
    use Bound::Included;

    let disk = Arc::new(InMemory::new());
    let open = || Engine::open(disk.clone(), "replica".into(), engine_options());
    let put = |key: u8| Op::Put { key: vec![key], value: Value::Null };
    let write = |key| Txn { success: vec![put(key)], ..Txn::default() };
    let apply_tail = async |engine: &mut Engine| -> Result<(), Error> {
        let point = (Included(vec![b'b']), Included(vec![b'b']));
        let txn = Txn {
            compares: vec![Compare::unchanged_since(point, 0)],
            success: vec![put(b'b')],
            failure: vec![put(b'f')],
        };
        let error = Conflict::History(VersionError::Compacted { requested: 0, watermark: 1 });
        let result = engine.apply(3, txn, Events::Collect).await;
        assert!(
            matches!(&result, Err(Error::Conflict(e)) if *e == error),
            "watermark {}: {result:?}",
            engine.reader().watermark()
        );
        assert_eq!(engine.applied(), 2);
        engine.apply(4, write(b'd'), Events::Skip).await?;
        assert_eq!(engine.reader().get(b"b", 4).await?, None);
        assert_eq!(engine.reader().get(b"f", 4).await?, None);
        Ok(())
    };
    let mut engine = open().await?;
    engine.apply(1, write(b'a'), Events::Skip).await?;
    engine.compact(1)?;
    engine.apply(2, write(b'c'), Events::Skip).await?;
    apply_tail(&mut engine).await?;
    engine.flush(2).await?;
    drop(engine);
    let mut recovered = open().await?;
    assert_eq!(recovered.applied(), 2);
    apply_tail(&mut recovered).await
}

/// A raise at the frozen revision belongs to the next compaction, even after another apply.
#[tokio::test]
async fn replay_history_after_frozen_flush() -> Result<(), Error> {
    let disk = Arc::new(InMemory::new());
    let open = || Engine::open(disk.clone(), "replica".into(), engine_options());
    let mut engine = open().await?;
    let success = vec![Op::Put { key: b"a".to_vec(), value: Value::Null }];
    engine.apply(4, Txn { success, ..Txn::default() }, Events::Skip).await?;
    engine.compact(1)?;
    let frozen = engine.freeze_flush(4)?;
    engine.compact(2)?;
    let txn = Txn { compares: vec![Compare::unchanged_since(all(), 2)], ..Txn::default() };
    let expected = engine.apply(7, txn.clone(), Events::Collect).await?;
    engine.compact(3)?;
    engine.install_flush(frozen.write().await?).await?;
    assert_eq!(engine.manifest().watermark, 1);
    engine.compact_runs(0..1).await?;
    drop(engine);
    let mut recovered = open().await?;
    assert_eq!(recovered.reader().watermark(), 2);
    assert_eq!(recovered.apply(7, txn, Events::Collect).await?, expected);
    Ok(())
}

/// The base is a value near the limit, alone in the oldest run, so windows
/// above it fold deltas with no base to resolve against.
#[hegel::test]
fn folding_deltas_changes_no_read(tc: TestCase) {
    runtime().block_on(async {
        let (mut engine, reference) = (open().await, Store::new());
        let width = 1 + index(&tc, 1);
        let base = |tc: &TestCase| Op::Put {
            key: KEYS[0].to_vec(),
            value: Value::Bytes(vec![7; MAX_VALUE_BYTES - index(tc, 2 * width)]),
        };
        apply(&tc, &mut engine, &reference, 1..=1, base).await;
        engine.flush(1).await.unwrap();
        let writes = 4 + index(&tc, 16) as Version;
        apply(&tc, &mut engine, &reference, 2..=writes, |tc| delta(tc, width)).await;
        engine.flush(writes).await.unwrap();
        compact(&tc, &mut engine, &reference, writes, tc.draw(gs::booleans())).await;
    });
}

#[hegel::test]
fn range_deletes_hide_the_same_versions_in_every_grouping(tc: TestCase) {
    runtime().block_on(async {
        let (mut engine, reference) = (open().await, Store::new());
        let writes = 2 + index(&tc, 18) as Version;
        apply(&tc, &mut engine, &reference, 1..=writes, range_delete).await;
        engine.flush(writes).await.unwrap();
        compact(&tc, &mut engine, &reference, writes, false).await;
    });
}
