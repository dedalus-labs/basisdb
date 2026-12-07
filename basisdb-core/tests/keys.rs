//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

#![allow(clippy::expect_used)]

use std::ops::Bound;

use basisdb_core::Value;
use basisdb_core::catalog;
use basisdb_core::keys::{self, Component, Decimal, Decoded};
use hegel::{TestCase, generators};

#[test]
fn catalog_key_golden_vectors() {
    assert_eq!(catalog::next(), [1, 0x88, 1, 0x88]);
    assert_eq!(catalog::description(109), [1, 0x88, 1, 0x8a, 1, 0xf5]);
    assert_eq!(catalog::row_prefix(110), [1, 0x88, 1, 0x8a, 1, 0xf6, 110, 1, 0x88]);
    assert_eq!(keys::encode([Component::Str("a\0")]), [2, b'a', 0, 255, 0, 1]);
    assert_eq!(keys::encode([Component::Int(-256)]), [1, 0x87, 0]);
    assert_eq!(keys::encode([Component::Int(-257)]), [1, 0x86, 254, 255]);
    let positive = Decimal::new(false, 1, &[1, 2, 0]).expect("decimal");
    let negative = Decimal::new(true, 1, &[1, 2]).expect("decimal");
    assert_eq!(keys::encode([Component::Decimal(positive)]), [6, 2, 0x89, 2, 3, 0]);
    assert_eq!(keys::encode([Component::Decimal(negative)]), [6, 0, 0x76, 253, 252, 255]);
}

#[test]
fn dataset_prefix_stops_before_the_next_id() {
    let span = keys::prefix(catalog::description(109));
    assert!(keys::overlaps(&span, &keys::single(catalog::description(109))));
    assert!(keys::overlaps(&span, &catalog::rows(109)));
    assert!(!keys::overlaps(&span, &keys::single(catalog::description(110))));
    assert!(!keys::overlaps(
        &span,
        &(Bound::Unbounded, Bound::Excluded(catalog::description(109)))
    ));
}

#[test]
fn invalid_tuple_encodings_are_refused() {
    for mut input in [&[1, 0xf6, 109][..], &[1, 0xff], &[1, 0xf7, 0], &[2, 0, 0]] {
        assert!(keys::decode(&mut input).is_err());
    }
}

/// Property: Within each tag, the key encoding is strictly monotone over value-order equivalence classes.
#[hegel::test]
fn ordered_integer_and_string_tuples_round_trip(tc: TestCase) {
    let a = tc.draw(generators::integers::<i64>());
    let b = tc.draw(generators::integers::<i64>());
    let first = tc.draw(generators::text());
    let second = tc.draw(generators::text());
    let left = keys::encode([Component::Int(a), Component::Str(&first)]);
    let right = keys::encode([Component::Int(b), Component::Str(&second)]);
    assert_eq!(left.cmp(&right), (a, &first).cmp(&(b, &second)));
    let mut input = left.as_slice();
    assert_eq!(keys::decode(&mut input), Ok(Decoded::Value(Value::Int(a))));
    assert_eq!(keys::decode(&mut input), Ok(Decoded::Value(Value::Str(first))));
    assert_eq!(input, b"");
}

#[test]
fn float_keys_canonicalize_signed_zero_and_nan() {
    let float = |value| keys::encode([Component::Float(value)]);
    assert_eq!(float(-0.0), float(0.0));
    assert_eq!(float(-f64::NAN), float(f64::NAN));
    for pair in [f64::NEG_INFINITY, -1.0, 0.0, 1.0, f64::INFINITY, f64::NAN].windows(2) {
        assert!(float(pair[0]) < float(pair[1]));
    }
}

#[test]
fn scalar_tags_decode_without_consuming_the_next_component() {
    let digits = [1, 4, 1];
    let encoded = keys::encode([
        Component::Bool(true),
        Component::Bytes(&[0, 252]),
        Component::Float(-17.0),
        Component::Decimal(Decimal::new(true, -9, &digits).expect("decimal")),
        Component::Null,
    ]);
    let mut input = encoded.as_slice();
    assert_eq!(keys::decode(&mut input), Ok(Decoded::Value(Value::Bool(true))));
    assert_eq!(keys::decode(&mut input), Ok(Decoded::Value(Value::Bytes(vec![0, 252]))));
    assert_eq!(
        keys::decode(&mut input),
        Ok(Decoded::Value(Value::Float(basisdb_core::OrderedF64::new(-17.0))))
    );
    assert_eq!(
        keys::decode(&mut input),
        Ok(Decoded::Decimal { negative: true, exponent: -9, digits: digits.to_vec() })
    );
    assert_eq!(keys::decode(&mut input), Ok(Decoded::Value(Value::Null)));
    assert_eq!(input, b"");
}
