//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Shredding and storage lose nothing: the rows of each segment, built and
//! read back from its file, hold the leaves of its documents.
//!
//! A leaf is a path and a typed scalar, or the JSON text of an array. JSON
//! nulls and empty objects have no leaves, so they are the only things the
//! columns may drop. A sealed segment sorts its rows, so each row's leaves
//! are compared as a multiset over the segment's documents. The corpus spans
//! several segments so row offsets and per-segment dictionaries are
//! exercised.

#![allow(clippy::expect_used, reason = "a failed expectation is a failed test")]

mod common;

use std::collections::BTreeSet;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use serde_json::Value;

use basisdb_columnar::segment::{InvalidLines, ScalarType, Segment};
use basisdb_columnar::store::{read_segment, write_segment};

const SEGMENTS: usize = 3;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Leaf {
    Bool(bool),
    Int(i64),
    Float(u64),
    Str(String),
    Json(String),
}

type Leaves = BTreeSet<(Vec<String>, Leaf)>;

fn document_leaves(value: &Value, path: &mut Vec<String>, leaves: &mut Leaves) {
    let leaf = match value {
        Value::Null => return,
        Value::Object(object) => {
            for (key, child) in object {
                path.push(key.clone());
                document_leaves(child, path, leaves);
                path.pop();
            }
            return;
        }
        Value::Bool(value) => Leaf::Bool(*value),
        Value::Number(number) => match number.as_i64() {
            Some(value) => Leaf::Int(value),
            None => Leaf::Float(number.as_f64().expect("a finite number").to_bits()),
        },
        Value::String(value) => Leaf::Str(value.clone()),
        Value::Array(_) => Leaf::Json(value.to_string()),
    };
    leaves.insert((path.clone(), leaf));
}

fn text(array: &ArrayRef, row: usize) -> String {
    match array.data_type() {
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_dictionary::<Int32Type>();
            let key = usize::try_from(dictionary.keys().value(row)).expect("a nonnegative key");
            dictionary.values().as_string::<i32>().value(key).to_owned()
        }
        _ => array.as_string::<i32>().value(row).to_owned(),
    }
}

/// An array's JSON text as `serde_json` writes it, so arrays compare as JSON
/// values whatever key order and number formatting the shredder's parser
/// keeps.
fn canonical(text: &str) -> String {
    serde_json::from_str::<Value>(text).expect("the shredder stores valid JSON").to_string()
}

fn segment_leaves(segment: &Segment, row: usize) -> Leaves {
    let mut leaves = Leaves::new();
    for column in segment.columns() {
        let array = &column.array;
        if array.is_null(row) {
            continue;
        }
        let leaf = match column.ty {
            ScalarType::Bool => Leaf::Bool(array.as_boolean().value(row)),
            ScalarType::Int => Leaf::Int(array.as_primitive::<Int64Type>().value(row)),
            ScalarType::Float => {
                Leaf::Float(array.as_primitive::<Float64Type>().value(row).to_bits())
            }
            ScalarType::Str => Leaf::Str(text(array, row)),
            ScalarType::Json => Leaf::Json(canonical(&text(array, row))),
        };
        leaves.insert((column.path.clone(), leaf));
    }
    leaves
}

/// Each row's leaves, in a fixed order.
fn rows_of(segment: &Segment) -> Vec<Leaves> {
    let mut rows: Vec<Leaves> =
        (0..segment.rows()).map(|row| segment_leaves(segment, row)).collect();
    rows.sort();
    rows
}

#[test]
fn round_trips_every_leaf() {
    let lines = common::corpus();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let chunk = lines.len().div_ceil(SEGMENTS);
    let mut checked = 0;
    let mut sorted = 0;
    let mut dictionaries = 0;
    for (index, chunk_lines) in lines.chunks(chunk).enumerate() {
        let first_line = index * chunk + 1;
        let built = Segment::build(chunk_lines, first_line, InvalidLines::Reject).expect("shreds");
        assert_eq!(built.skipped, 0);
        let file = dir.path().join(format!("segment-{index:06}.bdb"));
        write_segment(&built.segment, &file).expect("writes");
        let read = read_segment(&file, None).expect("reads");
        assert_eq!(read.rows(), chunk_lines.len());
        dictionaries += read
            .columns()
            .iter()
            .filter(|column| matches!(column.array.data_type(), DataType::Dictionary(_, _)))
            .count();
        let mut expected: Vec<Leaves> = chunk_lines
            .iter()
            .map(|line| {
                let document: Value = serde_json::from_str(line).expect("JSON");
                let mut leaves = Leaves::new();
                document_leaves(&document, &mut Vec::new(), &mut leaves);
                leaves
            })
            .collect();
        expected.sort();
        assert!(rows_of(&built.segment) == expected, "segment {index}");
        assert!(rows_of(&read) == expected, "segment {index} from disk");
        assert_eq!(read.order(), built.segment.order(), "segment {index} keeps its runs");
        sorted += usize::from(!built.segment.order().key().is_empty());
        checked += chunk_lines.len();
    }
    assert_eq!(checked, lines.len());
    assert_eq!(sorted, SEGMENTS, "every segment sorts itself");
    assert!(dictionaries > 0, "low-cardinality strings become dictionaries");
}
