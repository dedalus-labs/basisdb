//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Compares order numbers by value and other kinds only among themselves.

// Hegel's tests take their `TestCase` by value, and the draws sit near integers.
#![allow(
    clippy::needless_pass_by_value,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_precision_loss
)]

mod reference;

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::Bound;

use hegel::TestCase;
use hegel::generators as gs;

use basisdb_mvcc::{
    Compare, CompareResult, Conflict, Decimal, Events, KeyRange, Op, OrderedF64, PathSeg, Record,
    Store, Target, Txn, Value,
};

const RESULTS: [CompareResult; 4] =
    [CompareResult::Equal, CompareResult::NotEqual, CompareResult::Greater, CompareResult::Less];

const TWO_53: i64 = 1 << 53;

const EDGE_INTS: [i64; 13] = [
    0,
    1,
    -1,
    TWO_53 - 1,
    TWO_53,
    TWO_53 + 1,
    -TWO_53 - 1,
    -TWO_53,
    -TWO_53 + 1,
    i64::MAX,
    i64::MAX - 1,
    i64::MIN,
    i64::MIN + 1,
];

const EDGE_FLOATS: [f64; 20] = [
    0.0,
    -0.0,
    0.5,
    -0.5,
    1.0,
    -1.0,
    f64::NAN,
    -f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    9_007_199_254_740_991.0,
    9_007_199_254_740_992.0,
    9_007_199_254_740_994.0,
    -9_007_199_254_740_992.0,
    9_223_372_036_854_775_808.0,
    -9_223_372_036_854_775_808.0,
    f64::MAX,
    f64::MIN,
    f64::MIN_POSITIVE,
    5e-324,
];

fn point(key: &[u8]) -> KeyRange {
    (Bound::Included(key.to_vec()), Bound::Included(key.to_vec()))
}

fn passes(ordering: Ordering, result: CompareResult) -> bool {
    match result {
        CompareResult::Equal => ordering.is_eq(),
        CompareResult::NotEqual => ordering.is_ne(),
        CompareResult::Greater => ordering.is_gt(),
        CompareResult::Less => ordering.is_lt(),
    }
}

fn holds(stored: Value, target: Target, result: CompareResult) -> Result<bool, Conflict> {
    let record = Record { value: stored, create_revision: 1, version: 1 };
    Compare { keys: point(b"k"), target, result }.holds(Some((1, &record)))
}

fn field(name: &str) -> Vec<PathSeg> {
    vec![PathSeg::Key(name.to_owned())]
}

fn document(name: &str, value: Value) -> Value {
    Value::Map(BTreeMap::from([(name.to_owned(), value)]))
}

fn draw_int(tc: &TestCase) -> i64 {
    if tc.draw(gs::booleans()) {
        tc.draw(gs::sampled_from(EDGE_INTS.to_vec()))
    } else {
        tc.draw(gs::integers::<i64>())
    }
}

/// Mostly floats at or beside the integer, where rounding to f64 would decide wrongly.
fn draw_float(tc: &TestCase, int: i64) -> f64 {
    let near = int as f64;
    match tc.draw(gs::integers::<u8>().min_value(0).max_value(4)) {
        0 => tc.draw(gs::sampled_from(EDGE_FLOATS.to_vec())),
        1 => near,
        2 => near.next_up(),
        3 => near.next_down(),
        _ => tc.draw(gs::floats::<f64>()),
    }
}

fn decimal(coefficient: &str, scale: i64) -> Value {
    Value::Decimal(Decimal::new(coefficient.to_owned(), scale).unwrap())
}

fn float(value: f64) -> Value {
    Value::Float(OrderedF64::new(value))
}

fn check_numeric_pair(a: &Value, b: &Value) -> Ordering {
    let expected = reference::compare(a, b).unwrap();
    for result in RESULTS {
        assert_eq!(
            holds(a.clone(), Target::Value(b.clone()), result),
            Ok(passes(expected, result)),
            "{a:?} {result:?} {b:?}",
        );
        assert_eq!(
            holds(
                document("n", a.clone()),
                Target::Field { path: field("n"), value: b.clone() },
                result,
            ),
            Ok(passes(expected, result)),
            "field {a:?} {result:?} {b:?}",
        );
    }
    expected
}

fn draw_number(tc: &TestCase) -> Value {
    let integer = draw_int(tc);
    match tc.draw(gs::integers::<u8>().max_value(3)) {
        0 => Value::Int(integer),
        1 => float(draw_float(tc, integer)),
        2 => float(f64::from_bits(tc.draw(gs::integers::<u64>()))),
        _ => decimal(
            &integer.to_string(),
            tc.draw(gs::integers::<i64>().min_value(-400).max_value(1100)),
        ),
    }
}

/// Property: Numbers compare by value.
///
/// Invariant: exact numeric comparison agrees with a rational reference.
/// Witness: independent pairs and floats at and beside drawn integers.
#[hegel::test]
fn numbers_compare_by_value(tc: TestCase) {
    let (a, b) = (draw_number(&tc), draw_number(&tc));
    let ordering = check_numeric_pair(&a, &b);
    assert_eq!(check_numeric_pair(&b, &a), ordering.reverse());

    let int = draw_int(&tc);
    let (a, b) = (Value::Int(int), float(draw_float(&tc, int)));
    check_numeric_pair(&a, &b);
    check_numeric_pair(&b, &a);
}

#[test]
fn numeric_edge_matrix_matches_exact_reference() {
    let fractions = [
        decimal("0", 1000),
        decimal("-0", -1000),
        decimal("1", 1),
        decimal("-1", 1),
        decimal("1000000000000000055511151231257827021181583404541015625", 55),
        decimal("1", 324),
        decimal("49", 325),
        decimal("1", -309),
        decimal("-1", -309),
        decimal("9007199254740993", 0),
        decimal("-9223372036854775808", 0),
        decimal("922337203685477580800", 2),
        decimal(&"9".repeat(1000), 990),
    ];
    let edges: Vec<_> = EDGE_INTS
        .map(Value::Int)
        .into_iter()
        .chain(EDGE_FLOATS.map(float))
        .chain([
            float(0.1),
            float(f64::from_bits(0x7ff0_0000_0000_0001)),
            float(f64::from_bits(0xfff8_0000_0000_0055)),
        ])
        .chain(fractions)
        .collect();
    for a in &edges {
        for b in &edges {
            check_numeric_pair(a, b);
        }
    }
}

#[hegel::test]
fn numeric_comparison_is_a_total_preorder(tc: TestCase) {
    let (a, b, c) = (draw_number(&tc), draw_number(&tc), draw_number(&tc));
    let order = |a: &Value, b: &Value| {
        if holds(a.clone(), Target::Value(b.clone()), CompareResult::Less).unwrap() {
            Ordering::Less
        } else if holds(a.clone(), Target::Value(b.clone()), CompareResult::Equal).unwrap() {
            Ordering::Equal
        } else {
            assert!(holds(a.clone(), Target::Value(b.clone()), CompareResult::Greater).unwrap());
            Ordering::Greater
        }
    };
    assert_eq!(order(&a, &b), order(&b, &a).reverse());
    assert_eq!(order(&a, &a), Ordering::Equal);
    if order(&a, &b).is_le() && order(&b, &c).is_le() {
        assert!(order(&a, &c).is_le());
    }
}

/// What a one-compare transaction must do: take a branch, or be refused.
enum Expect {
    Branch(bool),
    Refused(&'static str, &'static str),
}

fn apply_guarded(store: &Store, compares: Vec<Compare>) -> Result<bool, Conflict> {
    let marker = b"branch".to_vec();
    let version = store.applied() + 1;
    let outcome = store.apply(
        version,
        Txn {
            compares,
            success: vec![Op::Put { key: marker.clone(), value: Value::Bool(true) }],
            failure: vec![Op::Put { key: marker.clone(), value: Value::Bool(false) }],
        },
        Events::Skip,
    )?;
    let written = store.get(&marker, version).unwrap().unwrap().record.value;
    assert_eq!(written, Value::Bool(outcome.succeeded));
    Ok(outcome.succeeded)
}

fn seed(store: &Store) {
    let account = Value::Map(BTreeMap::from([
        ("balance".to_owned(), Value::Int(25)),
        ("name".to_owned(), Value::Str("x".to_owned())),
        ("null".to_owned(), Value::Null),
    ]));
    let put = Op::Put { key: b"a".to_vec(), value: account };
    store.apply(1, Txn { success: vec![put], ..Default::default() }, Events::Skip).unwrap();
}

/// Property: Ordering across types is refused and writes nothing.
///
/// Invariant: equality across kinds is defined and false, null equals only
/// null, ints and floats order by value, and a greater or less compare
/// across any other kinds refuses the transaction with a typed error naming
/// both kinds, leaving the store as it was. Witness: a table of field and
/// whole-value compares applied through `Store::apply`, and a refusal that a
/// false compare before it does not mask.
#[test]
fn ordering_across_types_is_refused() {
    use CompareResult::{Equal, Greater, Less, NotEqual};
    let store = Store::new();
    seed(&store);
    let at = |name: &str, value: Value| Target::Field { path: field(name), value };
    let text = || Value::Str("25".to_owned());
    let float = |value: f64| Value::Float(OrderedF64::new(value));
    let cases = [
        (at("balance", float(10.0)), Greater, Expect::Branch(true)),
        (at("balance", float(25.0)), Equal, Expect::Branch(true)),
        (at("balance", decimal("2500", 2)), Equal, Expect::Branch(true)),
        (at("balance", float(25.5)), Less, Expect::Branch(true)),
        (at("balance", text()), Equal, Expect::Branch(false)),
        (at("balance", text()), NotEqual, Expect::Branch(true)),
        (at("balance", Value::Null), Equal, Expect::Branch(false)),
        (at("null", Value::Null), Equal, Expect::Branch(true)),
        (at("null", Value::Null), Greater, Expect::Refused("null", "null")),
        (at("null", Value::Null), NotEqual, Expect::Branch(false)),
        (at("null", Value::Int(0)), Equal, Expect::Branch(false)),
        (at("null", Value::Bool(false)), NotEqual, Expect::Branch(true)),
        (at("balance", text()), Greater, Expect::Refused("an int", "a string")),
        (at("name", Value::Int(1)), Less, Expect::Refused("a string", "an int")),
        (at("null", Value::Int(0)), Greater, Expect::Refused("null", "an int")),
        (at("balance", Value::Null), Less, Expect::Refused("an int", "null")),
        (Target::Value(Value::Int(1)), Greater, Expect::Refused("a map", "an int")),
        (Target::Value(Value::Null), Equal, Expect::Branch(false)),
        (Target::Value(Value::Map(BTreeMap::new())), Less, Expect::Refused("a map", "a map")),
    ];
    for (target, result, expect) in cases {
        let context = format!("{target:?} {result:?}");
        let applied = store.applied();
        let bytes = store.bytes();
        let outcome = apply_guarded(&store, vec![Compare { keys: point(b"a"), target, result }]);
        match expect {
            Expect::Branch(taken) => assert_eq!(outcome, Ok(taken), "{context}"),
            Expect::Refused(stored, target) => {
                assert_eq!(outcome, Err(Conflict::Unordered { stored, target }), "{context}");
                assert_eq!((store.applied(), store.bytes()), (applied, bytes), "{context}");
            }
        }
    }
    let false_first = vec![
        Compare { keys: point(b"a"), target: Target::Version(99), result: Equal },
        Compare { keys: point(b"a"), target: at("name", Value::Int(1)), result: Greater },
    ];
    let refused = Conflict::Unordered { stored: "a string", target: "an int" };
    assert_eq!(apply_guarded(&store, false_first), Err(refused.clone()));
    assert_eq!(refused.to_string(), "A compare cannot order a string against an int.");
}

/// Property: An absent field fails every compare.
///
/// Invariant: a path that selects nothing makes every compare false, even
/// one whose target kind could not be ordered against a present value, and
/// is never refused. Witness: every result against targets of every kind,
/// through a missing key, an index into a map, and a key with no live value.
#[test]
fn absent_field_fails_every_compare() {
    let store = Store::new();
    seed(&store);
    let targets = [
        Value::Null,
        Value::Bool(true),
        Value::Int(0),
        Value::Float(OrderedF64::new(0.0)),
        Value::Str(String::new()),
        Value::Bytes(Vec::new()),
        Value::List(Vec::new()),
        Value::Map(BTreeMap::new()),
        decimal("0", 2),
    ];
    let absent = [
        (point(b"a"), field("missing")),
        (point(b"a"), vec![PathSeg::Index(0)]),
        (point(b"a"), vec![PathSeg::Key("balance".to_owned()), PathSeg::Index(0)]),
        (point(b"absent"), field("balance")),
    ];
    for (keys, path) in &absent {
        for value in &targets {
            for result in RESULTS {
                let target = Target::Field { path: path.clone(), value: value.clone() };
                let context = format!("{keys:?} {target:?} {result:?}");
                let compare = Compare { keys: keys.clone(), target, result };
                assert_eq!(apply_guarded(&store, vec![compare]), Ok(false), "{context}");
            }
        }
    }
}

#[test]
fn containers_compare_recursively_by_value() {
    let left = Value::List(vec![document("n", Value::Int(1)), float(-f64::NAN), Value::Null]);
    let right = Value::List(vec![document("n", decimal("100", 2)), float(f64::NAN), Value::Null]);
    let different =
        Value::List(vec![document("missing", Value::Int(1)), float(f64::NAN), Value::Null]);
    for (a, b, equal) in [
        (left.clone(), right, true),
        (left.clone(), different, false),
        (left, Value::List(Vec::new()), false),
        (document("null", Value::Null), Value::Map(BTreeMap::new()), false),
    ] {
        let b = Target::Value(b);
        assert_eq!(holds(a.clone(), b.clone(), CompareResult::Equal), Ok(equal));
        assert_eq!(holds(a.clone(), b.clone(), CompareResult::NotEqual), Ok(!equal));
        for result in [CompareResult::Less, CompareResult::Greater] {
            assert!(matches!(holds(a.clone(), b.clone(), result), Err(Conflict::Unordered { .. })));
        }
    }
}

#[test]
fn scalar_compare_truth_table() {
    for (a, b, expected) in [
        (Value::Bool(false), Value::Bool(true), Ordering::Less),
        (Value::Str("z".into()), Value::Str("é".into()), Ordering::Less),
        (Value::Bytes(vec![1, 0]), Value::Bytes(vec![1, 255]), Ordering::Less),
    ] {
        for result in RESULTS {
            assert_eq!(
                holds(a.clone(), Target::Value(b.clone()), result),
                Ok(passes(expected, result))
            );
        }
    }
}

#[test]
fn decimal_preserves_scale_and_rejects_invalid_coefficients() {
    for (coefficient, scale) in [("100", 2), ("1", 0), ("0", 100), ("-12300", -10)] {
        let decimal = Decimal::new(coefficient.to_owned(), scale).unwrap();
        assert_eq!((decimal.coefficient(), decimal.scale()), (coefficient, scale));
        assert_eq!(decimal.payload_bytes(), coefficient.len() + 8);
    }
    let zero = Decimal::new("-0".into(), i64::MIN).unwrap();
    assert_eq!((zero.coefficient(), zero.scale()), ("0", i64::MIN));
    for invalid in ["", "NaN", "Inf", "-", "1.00", "1e2", "+1", " 1", "00", "-01", "١"] {
        assert!(Decimal::new(invalid.to_owned(), 0).is_err(), "{invalid}");
    }
}

#[test]
fn decimal_compare_handles_extreme_scales() {
    let big = decimal("1", i64::MIN);
    let small = decimal("1", i64::MAX);
    assert_eq!(holds(big.clone(), Target::Value(small.clone()), CompareResult::Greater), Ok(true));
    assert_eq!(
        holds(big, Target::Value(decimal("10", i64::MIN + 1)), CompareResult::Equal),
        Ok(true),
    );
    assert_eq!(holds(small, Target::Value(Value::Int(0)), CompareResult::Greater), Ok(true));
}

#[test]
fn a_later_unordered_key_refuses_a_range_compare() {
    let store = Store::new();
    let txn = Txn {
        success: vec![
            Op::Put { key: b"a".to_vec(), value: decimal("5", 1) },
            Op::Put { key: b"z".to_vec(), value: Value::List(Vec::new()) },
        ],
        ..Txn::default()
    };
    store.apply(1, txn, Events::Skip).unwrap();
    let size = store.bytes();
    let txn = Txn {
        compares: vec![Compare {
            keys: (Bound::Included(b"a".to_vec()), Bound::Included(b"z".to_vec())),
            target: Target::Value(Value::Int(1)),
            result: CompareResult::Greater,
        }],
        success: vec![Op::Put { key: b"success".to_vec(), value: Value::Null }],
        failure: vec![Op::Put { key: b"failure".to_vec(), value: Value::Null }],
    };
    assert_eq!(
        store.apply(2, txn, Events::Collect),
        Err(Conflict::Unordered { stored: "a list", target: "an int" }),
    );
    assert_eq!((store.applied(), store.bytes()), (1, size));
    for key in [b"success", b"failure"] {
        assert!(store.get(key, 1).unwrap().is_none());
    }
}
