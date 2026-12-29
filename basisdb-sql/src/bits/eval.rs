//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bit offsets for get/set start at zero. SQL string positions start at one.

use basisdb_mvcc::Value;

use super::{BitError, BitOp, LType, MAX_BITS, cast, input};

impl BitOp {
    /// Evaluate a strict operation. SQL null propagation precedes value checks.
    pub(crate) fn eval(self, args: &[Value]) -> Result<Value, BitError> {
        use Value::{Int, Str};
        if args.contains(&Value::Null) {
            return Ok(Value::Null);
        }
        let text = match (self, args) {
            (Self::Assign(ty), [Str(s)]) => input(s, ty)?,
            (Self::Cast(ty), [Str(s)]) => cast(s, ty)?,
            (Self::Cast(LType::Bit(Some(n))), [Int(i)]) => from_integer(*i, n)?,
            (Self::Count, [Str(s)]) => {
                return number(s.bytes().filter(|&b| b == b'1').count());
            }
            (Self::Length, [Str(s)]) => return number(s.chars().count()),
            (Self::Repeat, [Str(s), Int(n)]) => repeat(s, *n)?,
            (Self::Position, [Str(needle), Str(text)]) => {
                // PostgreSQL defines even an empty needle in an empty bit string as absent.
                if text.is_empty() {
                    return Ok(Int(0));
                }
                return number(text.find(needle).map_or(0, |i| i + 1));
            }
            (Self::Substring, [Str(s), Int(start), count @ ..]) => {
                substring(s, int4(*start)?, optional_count(count)?)?.to_owned()
            }
            (Self::Overlay, [Str(s), Str(insert), Int(start), count @ ..]) => {
                overlay(s, insert, int4(*start)?, optional_count(count)?)?
            }
            (Self::Get, [Str(s), Int(index)]) => {
                let pos = offset(s, *index)?;
                return Ok(Int(i64::from(s.as_bytes()[pos] == b'1')));
            }
            (Self::Set, [Str(s), Int(index), Int(new_bit)]) => {
                let pos = offset(s, *index)?;
                let digit = match *new_bit {
                    0 => "0",
                    1 => "1",
                    _ => return Err(BitError::InvalidBit),
                };
                join(&s[..pos], digit, &s[pos + 1..])?
            }
            (Self::Concat, [Str(a), Str(b)]) => join(a, b, "")?,
            (Self::And, [Str(a), Str(b)]) => combine(a, b, "AND", |x, y| x & y)?,
            (Self::Or, [Str(a), Str(b)]) => combine(a, b, "OR", |x, y| x | y)?,
            (Self::Xor, [Str(a), Str(b)]) => combine(a, b, "XOR", |x, y| x ^ y)?,
            (Self::Not, [Str(s)]) => s.bytes().map(|b| char::from(b ^ 1)).collect(),
            (Self::ShiftLeft | Self::ShiftRight, [Str(s), Int(n)]) => {
                shift(s, int4(*n)?, self == Self::ShiftLeft)?
            }
            _ => return Err(BitError::InvalidOperands),
        };
        Ok(Str(text))
    }
}

fn int4(n: i64) -> Result<i32, BitError> {
    i32::try_from(n).map_err(|_| BitError::Overflow)
}

fn number(n: usize) -> Result<Value, BitError> {
    i64::try_from(n).map(Value::Int).map_err(|_| BitError::Overflow)
}

fn optional_count(count: &[Value]) -> Result<Option<i32>, BitError> {
    match count {
        [] => Ok(None),
        [Value::Int(length)] => int4(*length).map(Some),
        _ => Err(BitError::InvalidOperands),
    }
}

fn offset(s: &str, index: i64) -> Result<usize, BitError> {
    let last = i64::try_from(s.len()).map_err(|_| BitError::Limit)? - 1;
    let pos = usize::try_from(index).map_err(|_| BitError::Index { index, last })?;
    if pos >= s.len() {
        return Err(BitError::Index { index, last });
    }
    if !s.is_char_boundary(pos) || !s.is_char_boundary(pos + 1) {
        return Err(BitError::InvalidOperands);
    }
    Ok(pos)
}

fn join(left: &str, middle: &str, right: &str) -> Result<String, BitError> {
    let parts = [left, middle, right];
    let mut remaining = MAX_BITS;
    for part in parts {
        remaining = remaining.checked_sub(part.len()).ok_or(BitError::Limit)?;
    }
    Ok(parts.concat())
}

fn repeat(s: &str, count: i64) -> Result<String, BitError> {
    if s.is_empty() || count <= 0 {
        return Ok(String::new());
    }
    let n = usize::try_from(int4(count)?).map_err(|_| BitError::Overflow)?;
    if n > MAX_BITS / s.len() {
        return Err(BitError::Limit);
    }
    Ok(s.repeat(n))
}

fn from_integer(value: i64, width: u32) -> Result<String, BitError> {
    if width as usize > MAX_BITS {
        return Err(BitError::Limit);
    }
    // Beyond the source width arithmetic right shift repeats the sign bit.
    Ok((0..width).rev().map(|i| if (value >> i.min(63)) & 1 == 0 { '0' } else { '1' }).collect())
}

fn combine(
    left: &str,
    right: &str,
    name: &'static str,
    op: impl Fn(bool, bool) -> bool,
) -> Result<String, BitError> {
    if left.len() != right.len() {
        return Err(BitError::Mismatch(name));
    }
    Ok(left
        .bytes()
        .zip(right.bytes())
        .map(|(a, b)| if op(a == b'1', b == b'1') { '1' } else { '0' })
        .collect())
}

fn shift(s: &str, count: i32, left: bool) -> Result<String, BitError> {
    let width = s.len().min(count.unsigned_abs() as usize);
    if left == (count >= 0) {
        let rest = s.get(width..).ok_or(BitError::InvalidOperands)?;
        join(rest, &"0".repeat(width), "")
    } else {
        let rest = s.get(..s.len() - width).ok_or(BitError::InvalidOperands)?;
        join(&"0".repeat(width), rest, "")
    }
}

/// Compute the exclusive endpoint before clipping either bound. A start
/// less than one consumes the corresponding part of the requested length.
fn substring(s: &str, start: i32, count: Option<i32>) -> Result<&str, BitError> {
    if count.is_some_and(|n| n < 0) {
        return Err(BitError::NegativeLength);
    }
    let first = i64::from(start) - 1;
    let last = count.map(|n| first + i64::from(n));
    let len = i64::try_from(s.len()).map_err(|_| BitError::Limit)?;
    let clamp = |pos: i64| usize::try_from(pos.clamp(0, len)).map_err(|_| BitError::Limit);
    let range = clamp(first)?..clamp(last.unwrap_or(len))?;
    s.get(range).ok_or(BitError::InvalidOperands)
}

fn overlay(s: &str, insert: &str, start: i32, count: Option<i32>) -> Result<String, BitError> {
    if start <= 0 {
        return Err(BitError::NegativeLength);
    }
    let n = count.unwrap_or(i32::try_from(insert.len()).map_err(|_| BitError::Limit)?);
    let end = start.checked_add(n).ok_or(BitError::Overflow)?;
    join(substring(s, 1, Some(start - 1))?, insert, substring(s, end, None)?)
}
