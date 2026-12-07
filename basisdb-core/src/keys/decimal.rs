//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use super::{Decoded, InvalidKey, integer};

/// Decimal key as normalized significant digits and a scientific exponent.
/// An exponent of zero puts the decimal point after the first digit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decimal<'a> {
    negative: bool,
    exponent: i64,
    digits: &'a [u8],
}

impl<'a> Decimal<'a> {
    /// Normalize numerical digits, each in the range 0 through 9.
    pub fn new(negative: bool, exponent: i64, digits: &'a [u8]) -> Result<Self, InvalidKey> {
        if digits.is_empty() || digits.iter().any(|&digit| digit > 9) {
            return Err(InvalidKey);
        }
        let Some(start) = digits.iter().position(|&digit| digit != 0) else {
            return Ok(Self { negative: false, exponent: 0, digits: &[] });
        };
        let end = digits.iter().rposition(|&digit| digit != 0).ok_or(InvalidKey)? + 1;
        let exponent = exponent
            .checked_sub(i64::try_from(start).map_err(|_| InvalidKey)?)
            .ok_or(InvalidKey)?;
        Ok(Self { negative, exponent, digits: &digits[start..end] })
    }

    pub(super) fn append(self, out: &mut Vec<u8>) {
        if self.digits.is_empty() {
            out.push(1);
            return;
        }
        out.push(if self.negative { 0 } else { 2 });
        let start = out.len();
        integer::append(self.exponent, out);
        out.extend(self.digits.iter().map(|digit| digit + 1));
        out.push(0);
        if self.negative {
            for byte in &mut out[start..] {
                *byte = !*byte;
            }
        }
    }
}

pub(super) fn decode(input: &mut &[u8]) -> Result<Decoded, InvalidKey> {
    let (&sign, rest) = input.split_first().ok_or(InvalidKey)?;
    *input = rest;
    let negative = match sign {
        0 => true,
        1 => return Ok(Decoded::Decimal { negative: false, exponent: 0, digits: Vec::new() }),
        2 => false,
        _ => return Err(InvalidKey),
    };

    // Only the exponent needs temporary storage when decoding a negative.
    let mut exponent_bytes = [0; 9];
    let exponent_len = rest.len().min(exponent_bytes.len());
    for (decoded, &byte) in exponent_bytes.iter_mut().zip(rest) {
        *decoded = if negative { !byte } else { byte };
    }
    let mut exponent_input = &exponent_bytes[..exponent_len];
    let exponent = integer::decode(&mut exponent_input)?;
    let mut digits = Vec::new();
    for (offset, &byte) in rest[exponent_len - exponent_input.len()..].iter().enumerate() {
        let byte = if negative { !byte } else { byte };
        match byte {
            0 => {
                if digits.first().is_none_or(|digit| *digit == 0) || digits.last() == Some(&0) {
                    return Err(InvalidKey);
                }
                *input = &rest[exponent_len - exponent_input.len() + offset + 1..];
                return Ok(Decoded::Decimal { negative, exponent, digits });
            }
            1..=10 => digits.push(byte - 1),
            _ => return Err(InvalidKey),
        }
    }
    Err(InvalidKey)
}
