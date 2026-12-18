//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The columnar executor returns exactly what the reference interpreter
//! returns, value for value with no float tolerance.
//!
//! The corpus is shredded into segment files of 70,000 rows and read back
//! with each plan's projection, so a file holds two record batches that
//! share its dictionaries, and the files have different dictionaries. Each
//! plan runs on the segments `read_table` returns and as `execute_table`
//! scans the files. Besides the five `JSONBench` plans, the cases cover what
//! those plans do not reach. A path with values of four types is read
//! untyped, typed and cast. Comparisons use integer, float and boolean
//! literals, and `In` mixed items. Plans group by a computed boolean and take
//! the first groups by a `min` or `max`, over an input with nulls among the
//! selected rows and without. Projections return rows: fields under a filter,
//! a mixed-type field ordered with ties across morsels and segments, and
//! whole and partial documents rebuilt from their columns.
//!
//! Sealed segments sort their rows, and a projection without `order_by`
//! promises no order, so its rows compare as a multiset; under a limit, they
//! must be that many of the rows the plan returns without one.

#![allow(clippy::expect_used, clippy::panic, reason = "a failed expectation is a failed test")]

mod common;

use common::{COLLECTIONS, KINDS, OPERATIONS, Rng, START_MICROS};

use basisdb_columnar::exec;
use basisdb_columnar::jsonbench::jsonbench_plans;
use basisdb_columnar::plan::{Agg, Expr, Out, Plan, Scalar, Table};
use basisdb_columnar::reference;
use basisdb_columnar::segment::{InvalidLines, Segment};
use basisdb_columnar::store::{
    Catalog, ClusterKey, SegmentEntry, read_segment, read_segment_with_key, read_table,
    write_catalog, write_segment, write_segment_with_key,
};

const SEGMENT_LINES: usize = 70_000;

fn path(keys: &[&str]) -> Expr {
    Expr::Path(keys.iter().map(ToString::to_string).collect())
}

fn value() -> Expr {
    path(&["commit", "record", "value"])
}

fn eq(a: Expr, b: Scalar) -> Expr {
    Expr::Eq(Box::new(a), Box::new(Expr::Lit(b)))
}

fn grouped(group_by: Vec<Expr>, aggs: Vec<Agg>, filter: Option<Expr>) -> Plan {
    let keys = group_by.len();
    let mut output: Vec<(String, Out)> =
        (0..keys).map(|index| (format!("key{index}"), Out::Group(index))).collect();
    output.extend((0..aggs.len()).map(|index| (format!("agg{index}"), Out::Agg(index))));
    Plan { filter, group_by, aggs, output, order_by: vec![(0, false)], limit: None }
}

/// The first `limit` groups by their one aggregate, the shape whose batches
/// a threshold may skip.
fn top(group_by: Expr, agg: Agg, descending: bool, limit: usize) -> Plan {
    Plan {
        order_by: vec![(1, descending)],
        limit: Some(limit),
        ..grouped(vec![group_by], vec![agg], None)
    }
}

fn extra_plans() -> Vec<Plan> {
    let casted = Expr::CastInt(Box::new(path(&["time_us"])));
    vec![
        top(path(&["did"]), Agg::Max(casted.clone()), true, 3),
        top(path(&["kind"]), Agg::Min(casted.clone()), false, 2),
        top(path(&["did"]), Agg::Min(value()), false, 4),
        grouped(vec![value()], vec![Agg::CountStar, Agg::CountDistinct(path(&["did"]))], None),
        grouped(
            vec![path(&["kind"])],
            vec![Agg::Min(value()), Agg::Max(Expr::CastInt(Box::new(value())))],
            None,
        ),
        grouped(vec![], vec![Agg::CountStar, Agg::Min(casted.clone()), Agg::Max(casted)], None),
        grouped(vec![], vec![Agg::CountStar], Some(eq(value(), Scalar::Int(7)))),
        grouped(vec![], vec![Agg::CountStar], Some(eq(value(), Scalar::Float(12.5)))),
        grouped(vec![], vec![Agg::CountStar], Some(eq(value(), Scalar::Bool(true)))),
        grouped(vec![], vec![Agg::CountStar], Some(eq(path(&["missing"]), Scalar::Int(1)))),
        grouped(
            vec![eq(path(&["kind"]), Scalar::Str("commit".into()))],
            vec![Agg::CountDistinct(value())],
            Some(Expr::In(
                Box::new(value()),
                vec![Scalar::Int(3), Scalar::Str("v4".into()), Scalar::Bool(false), Scalar::Null],
            )),
        ),
        grouped(
            vec![Expr::HourOfMicros(Box::new(path(&["time_us"])))],
            vec![Agg::CountStar],
            Some(Expr::Eq(Box::new(path(&["did"])), Box::new(path(&["did"])))),
        ),
    ]
}

fn projected(output: Vec<(&str, Out)>, filter: Option<Expr>) -> Plan {
    let output = output.into_iter().map(|(name, out)| (name.to_owned(), out)).collect();
    Plan { filter, group_by: vec![], aggs: vec![], output, order_by: vec![], limit: None }
}

fn projections() -> Vec<Plan> {
    let row = |expr| Out::Expr(expr);
    let micros = || row(Expr::CastInt(Box::new(path(&["time_us"]))));
    let identity = eq(path(&["kind"]), Scalar::Str("identity".into()));
    let fields = projected(
        vec![
            ("did", row(path(&["did"]))),
            ("seq", row(path(&["identity", "seq"]))),
            ("ms", Out::DivInt(Box::new(Out::Sub(Box::new(micros()), Box::new(micros()))), 1000)),
        ],
        Some(identity),
    );
    let ordered = Plan {
        order_by: vec![(0, true)],
        limit: Some(10),
        ..projected(
            vec![
                ("value", row(value())),
                ("did", row(path(&["did"]))),
                ("record", Out::Document(vec!["commit".into(), "record".into()])),
            ],
            None,
        )
    };
    let documents =
        Plan { limit: Some(5), ..projected(vec![("data", Out::Document(vec![]))], None) };
    let late = Plan {
        limit: Some(5),
        ..projected(
            vec![("langs", Out::Document(vec!["commit".into(), "record".into(), "langs".into()]))],
            Some(eq(path(&["commit", "operation"]), Scalar::Str("update".into()))),
        )
    };
    vec![fields, ordered, documents, late]
}

/// Writes the corpus as a table of segment files.
fn write_table(lines: &[String], dir: &std::path::Path) -> Vec<Segment> {
    let mut catalog = Catalog::default();
    let mut segments = Vec::new();
    for (index, chunk) in lines.chunks(SEGMENT_LINES).enumerate() {
        let built = Segment::build(chunk, index * SEGMENT_LINES + 1, InvalidLines::Reject);
        let segment = built.expect("shreds").segment;
        let file = format!("segment-{index:06}.bdb");
        write_segment(&segment, &dir.join(&file)).expect("writes");
        catalog.segments.push(SegmentEntry { file, rows: chunk.len() });
        segments.push(segment);
    }
    write_catalog(dir, &catalog).expect("writes the catalog");
    segments
}

/// Rows in a total order, for comparing results that promise none.
fn sorted(mut rows: Vec<Vec<Scalar>>) -> Vec<Vec<Scalar>> {
    rows.sort_by(|a, b| {
        let mut order = a.iter().zip(b).map(|(a, b)| a.total_cmp(b));
        order.find(|order| order.is_ne()).unwrap_or(std::cmp::Ordering::Equal)
    });
    rows
}

/// The reference result, including every eligible row for an unordered projection.
fn expected(plan: &Plan, lines: &[String]) -> Table {
    let unlimited;
    let plan = if plan.is_projection() && plan.order_by.is_empty() {
        unlimited = Plan { limit: None, ..plan.clone() };
        &unlimited
    } else {
        plan
    };
    reference::execute(plan, lines).expect("the reference runs")
}

/// Asserts that `actual` is a result `plan` may return.
fn assert_allowed(plan: &Plan, expected: &Table, actual: &Table, label: &str) {
    if !plan.is_projection() || !plan.order_by.is_empty() {
        assert_eq!(actual, expected, "{label}");
        return;
    }
    assert_eq!(actual.columns, expected.columns, "{label}");
    let Some(limit) = plan.limit.filter(|&limit| limit < expected.rows.len()) else {
        assert_eq!(sorted(actual.rows.clone()), sorted(expected.rows.clone()), "{label}");
        return;
    };
    assert_eq!(actual.rows.len(), limit, "{label}");
    let mut remaining = expected.rows.clone();
    for row in &actual.rows {
        let index = remaining.iter().position(|candidate| candidate == row);
        remaining
            .swap_remove(index.unwrap_or_else(|| panic!("{label}: {row:?} is not a result row")));
    }
}

#[test]
fn matches_reference() {
    let lines = common::corpus();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let built = write_table(&lines, dir.path());
    let plans = jsonbench_plans();
    let extra = plans.len()..plans.len() + extra_plans().len();
    for (index, plan) in plans.into_iter().chain(extra_plans()).chain(projections()).enumerate() {
        let segments = read_table(dir.path(), plan.paths().as_deref()).expect("reads the table");
        let actual = exec::execute(&plan, &segments).expect("the executor runs");
        let scanned = exec::execute_table(&plan, dir.path()).expect("the executor scans");
        let whole = exec::execute(&plan, &built).expect("the executor runs across morsels");
        assert!(extra.contains(&index) || !actual.rows.is_empty(), "plan {index} returns rows");
        let expected = expected(&plan, &lines);
        assert_allowed(&plan, &expected, &actual, &format!("plan {index}"));
        assert_allowed(&plan, &expected, &scanned, &format!("plan {index} scanned from files"));
        assert_allowed(&plan, &expected, &whole, &format!("plan {index} across morsels"));
    }
}

#[test]
fn randomized_sorted_segments_match_reference_before_and_after_round_trip() {
    let kind = path(&["kind"]);
    let collection = path(&["commit", "collection"]);
    let time = path(&["time_us"]);
    let did = path(&["did"]);
    let grouped_runs = grouped(
        vec![kind.clone(), collection.clone()],
        vec![
            Agg::CountStar,
            Agg::CountDistinct(did.clone()),
            Agg::Min(time.clone()),
            Agg::Max(time),
        ],
        Some(Expr::In(Box::new(kind), vec![Scalar::Str("commit".into()), Scalar::Null])),
    );
    let grouped_hours = grouped(
        vec![Expr::HourOfMicros(Box::new(Expr::CastInt(Box::new(value())))), collection.clone()],
        vec![Agg::CountStar],
        None,
    );
    let projected = projected(
        vec![("did", Out::Expr(did)), ("collection", Out::Expr(collection.clone()))],
        Some(eq(collection, Scalar::Str("app.bsky.feed.post".into()))),
    );
    let plans: Vec<_> = jsonbench_plans()
        .into_iter()
        .chain(extra_plans())
        .chain([grouped_runs, grouped_hours, projected])
        .collect();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let plain = dir.path().join("plain.bdb");
    let encrypted = dir.path().join("encrypted.bdb");
    let key = ClusterKey::from_bytes(&[0x42; 32]).expect("a cluster key");
    for seed in 1..=8 {
        let lines = run_corpus(seed, 3500 + usize::try_from(seed).expect("a small seed") * 199);
        let built = Segment::build(&lines, 1, InvalidLines::Reject).expect("shreds").segment;
        assert!(built.order().key().iter().any(|(path, _)| path == &["commit", "collection"]));
        assert!(built.order().ends().len() < lines.len() / 16);
        write_segment(&built, &plain).expect("writes plaintext");
        let mut catalog = Catalog::default();
        catalog.segments.push(SegmentEntry { file: "plain.bdb".into(), rows: built.rows() });
        write_catalog(dir.path(), &catalog).expect("writes the catalog");
        let (_, identity) =
            write_segment_with_key(&built, &encrypted, &key).expect("writes authenticated frames");
        assert!(read_segment(&encrypted, None).is_err());
        for (index, plan) in plans.iter().enumerate() {
            let paths = plan.paths();
            let plain = read_segment(&plain, paths.as_deref()).expect("reads plaintext");
            let encrypted = read_segment_with_key(&encrypted, paths.as_deref(), &key, identity)
                .expect("reads authenticated frames");
            let expected = expected(plan, &lines);
            let scanned = exec::execute_table(plan, dir.path()).expect("scans sorted batches");
            assert_allowed(plan, &expected, &scanned, &format!("seed {seed}, plan {index}, scan"));
            for (source, segment) in
                [("memory", &built), ("disk", &plain), ("encrypted", &encrypted)]
            {
                assert_eq!(segment.order(), built.order());
                let actual = exec::execute(plan, std::slice::from_ref(segment)).expect("executes");
                assert_allowed(
                    plan,
                    &expected,
                    &actual,
                    &format!("seed {seed}, plan {index}, {source}"),
                );
            }
        }
    }
}

/// Randomized low-cardinality events that form runs, with high-cardinality
/// inputs to the remaining aggregates and some missing sort values.
pub(crate) fn run_corpus(seed: u64, rows: usize) -> Vec<String> {
    let mut rng = Rng(seed);
    (0..rows).map(|row| {
        let kind = rng.pick(&KINDS);
        let did = format!("did:plc:{}", rng.below(1400));
        let micros = START_MICROS + row as u64 * 10_000_000_000;
        let mut event = serde_json::json!({ "kind": kind, "did": did, "time_us": micros });
        if kind == "commit" && rng.below(12) > 0 {
            event["commit"] = serde_json::json!({
                "operation": rng.pick(&OPERATIONS),
                "collection": rng.pick(&COLLECTIONS),
                "record": { "value": if rng.below(2) == 0 { Some(rng.below(7)) } else { None } },
            });
        }
        event.to_string()
    }).collect()
}

#[test]
fn dictionary_groups_cross_batches_and_segments_with_ties_and_overflow() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let mut lines:Vec<_>=(0..(SEGMENT_LINES+12_000)).map(|i|{
        let id=(i*37)%2048;
        let ts=match i {
            0=>i64::MIN,
            71_680=>i64::MAX,
            _=>i64::try_from(i/16).expect("small timestamp"),
        };
        format!(r#"{{"kind":"commit","commit":{{"operation":"create","collection":"app.bsky.feed.post"}},"did":"user{id}","time_us":{ts}}}"#)
    }).collect();
    for variant in ["dense", "nullable", "mixed"] {
        if variant == "nullable" {
            lines[2] = lines[2].replace(r#""user74""#, "null");
        }
        if variant == "mixed" {
            lines[3] = lines[3].replace(r#""time_us":0"#, r#""time_us":"7""#);
        }
        write_table(&lines, dir.path());
        for plan in jsonbench_plans().iter().skip(3) {
            let result = exec::execute_table(plan, dir.path()).expect("reads dictionary groups");
            assert_eq!(result, expected(plan, &lines), "{variant}");
        }
    }
}
