//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Canonical ordered tuple keys for the tenant catalog.

mod decimal;
mod integer;

use std::ops::Bound;

pub use decimal::Decimal;
use thiserror::Error;

use crate::Value;
use crate::txn::KeyRange;

const CANONICAL_NAN: u64 = 0x7ff8_0000_0000_0000;

/// One scalar in an ordered tuple.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Component<'a> {
    Int(i64),
    Str(&'a str),
    Bool(bool),
    Bytes(&'a [u8]),
    Float(f64),
    Decimal(Decimal<'a>),
    Null,
}

/// A key has an unsupported component or an invalid encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid ordered key component")]
pub struct InvalidKey;

impl<'a> TryFrom<&'a Value> for Component<'a> {
    type Error = InvalidKey;

    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        Ok(match value {
            Value::Int(n) => Self::Int(*n),
            Value::Str(s) => Self::Str(s),
            Value::Bool(b) => Self::Bool(*b),
            Value::Bytes(b) => Self::Bytes(b),
            Value::Float(n) => Self::Float(n.get()),
            Value::Null => Self::Null,
            Value::List(_) | Value::Map(_) => return Err(InvalidKey),
        })
    }
}

/// Encode components in order. Concatenation is also tuple concatenation.
pub fn encode<'a>(components: impl IntoIterator<Item = Component<'a>>) -> Vec<u8> {
    let mut out = Vec::new();
    for component in components {
        append(component, &mut out);
    }
    out
}

/// Append one complete component to a tuple.
pub fn append(component: Component<'_>, out: &mut Vec<u8>) {
    match component {
        Component::Int(n) => {
            out.push(1);
            integer::append(n, out);
        }
        Component::Str(s) => {
            out.push(2);
            escape(s.as_bytes(), out);
        }
        Component::Bool(b) => out.extend([3, u8::from(b)]),
        Component::Bytes(b) => {
            out.push(4);
            escape(b, out);
        }
        Component::Float(n) => {
            out.push(5);
            let bits = if n == 0.0 {
                0
            } else if n.is_nan() {
                CANONICAL_NAN
            } else {
                n.to_bits()
            };
            let ordered = if bits >> 63 == 0 { bits ^ (1 << 63) } else { !bits };
            out.extend(ordered.to_be_bytes());
        }
        Component::Decimal(n) => {
            out.push(6);
            n.append(out);
        }
        Component::Null => out.push(255),
    }
}

fn escape(bytes: &[u8], out: &mut Vec<u8>) {
    for &byte in bytes {
        out.push(byte);
        if byte == 0 {
            out.push(255);
        }
    }
    out.extend([0, 1]);
}

/// One decoded tuple component. Decimal digits use scientific notation.
#[derive(Clone, Debug, PartialEq)]
pub enum Decoded {
    Value(Value),
    Decimal { negative: bool, exponent: i64, digits: Vec<u8> },
}

/// Decode one component and leave the remainder of the tuple in `input`.
pub fn decode(input: &mut &[u8]) -> Result<Decoded, InvalidKey> {
    let (&tag, rest) = input.split_first().ok_or(InvalidKey)?;
    *input = rest;
    let value = match tag {
        1 => Value::Int(integer::decode(input)?),
        2 => Value::Str(String::from_utf8(unescape(input)?).map_err(|_| InvalidKey)?),
        3 => {
            let (&byte, rest) = input.split_first().ok_or(InvalidKey)?;
            *input = rest;
            Value::Bool(match byte {
                0 => false,
                1 => true,
                _ => return Err(InvalidKey),
            })
        }
        4 => Value::Bytes(unescape(input)?),
        5 => {
            let (bytes, rest) = input.split_first_chunk::<8>().ok_or(InvalidKey)?;
            *input = rest;
            let code = u64::from_be_bytes(*bytes);
            let bits = if code >> 63 == 0 { !code } else { code ^ (1 << 63) };
            let float = f64::from_bits(bits);
            if bits == (-0.0_f64).to_bits() || (float.is_nan() && bits != CANONICAL_NAN) {
                return Err(InvalidKey);
            }
            Value::Float(crate::OrderedF64::new(float))
        }
        6 => return decimal::decode(input),
        255 => Value::Null,
        _ => return Err(InvalidKey),
    };
    Ok(Decoded::Value(value))
}

/// The half-open span containing precisely the keys with this prefix.
pub fn prefix(prefix: Vec<u8>) -> KeyRange {
    let mut end = prefix.clone();
    while end.last() == Some(&255) {
        end.pop();
    }
    let upper = if let Some(last) = end.last_mut() {
        *last += 1;
        Bound::Excluded(end)
    } else {
        Bound::Unbounded
    };
    (Bound::Included(prefix), upper)
}

/// The inclusive span containing one key.
pub fn single(key: Vec<u8>) -> KeyRange {
    (Bound::Included(key.clone()), Bound::Included(key))
}

/// Whether two key ranges contain a common key.
pub fn overlaps(a: &KeyRange, b: &KeyRange) -> bool {
    fn before(end: &Bound<Vec<u8>>, start: &Bound<Vec<u8>>) -> bool {
        match (end, start) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
            (Bound::Included(a), Bound::Included(b)) => a < b,
            (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => {
                a <= b
            }
        }
    }
    !before(&a.1, &b.0) && !before(&b.1, &a.0)
}

/// Decode a whole byte component.
pub fn decode_bytes(mut input: &[u8]) -> Result<Vec<u8>, InvalidKey> {
    let Decoded::Value(Value::Bytes(value)) = decode(&mut input)? else { return Err(InvalidKey) };
    if !input.is_empty() {
        return Err(InvalidKey);
    }
    Ok(value)
}

fn unescape(input: &mut &[u8]) -> Result<Vec<u8>, InvalidKey> {
    let mut out = Vec::new();
    while let Some((&byte, rest)) = input.split_first() {
        *input = rest;
        if byte != 0 {
            out.push(byte);
            continue;
        }
        let (&escape, rest) = input.split_first().ok_or(InvalidKey)?;
        *input = rest;
        match escape {
            1 => return Ok(out),
            255 => out.push(0),
            _ => return Err(InvalidKey),
        }
    }
    Err(InvalidKey)
}
