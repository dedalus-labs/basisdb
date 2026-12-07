//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Ordered numeric components of the typed tuple format in spec 07.

use basisdb_mvcc::Decimal;
use thiserror::Error;

const FLOAT: u8 = 0x05;
const DECIMAL: u8 = 0x06;
const DEC_NEGATIVE: u8 = 0x00;
const DEC_ZERO: u8 = 0x01;
const DEC_POSITIVE: u8 = 0x02;
const VARINT_ZERO: u8 = 0x88;
const VARINT_SMALL_MAX: u8 = 109;

/// The scientific exponent of a decimal is outside the ordered key format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("The decimal exponent {0} does not fit in an ordered key.")]
pub struct DecimalKeyExponent(pub i128);

/// Append a float component, writing each numeric equivalence class once.
pub fn encode_float(value: f64, out: &mut Vec<u8>) {
    const SIGN: u64 = 1 << 63;
    const NAN: u64 = 0x7ff8_0000_0000_0000;
    let bits = if value.is_nan() {
        NAN
    } else if value == 0.0 {
        0
    } else {
        value.to_bits()
    };
    let ordered = if bits & SIGN == 0 { bits ^ SIGN } else { !bits };
    out.push(FLOAT);
    out.extend_from_slice(&ordered.to_be_bytes());
}

/// Append a decimal component in canonical scientific form.
pub fn encode_decimal(value: &Decimal, out: &mut Vec<u8>) -> Result<(), DecimalKeyExponent> {
    let (negative, exponent, digits) = value.key_parts();
    if digits.is_empty() {
        out.extend_from_slice(&[DECIMAL, DEC_ZERO]);
        return Ok(());
    }
    let exponent = i64::try_from(exponent).map_err(|_| DecimalKeyExponent(exponent))?;
    out.extend_from_slice(&[DECIMAL, if negative { DEC_NEGATIVE } else { DEC_POSITIVE }]);
    let start = out.len();
    encode_exponent(exponent, out);
    out.extend(digits.bytes().map(|digit| digit - b'0' + 1));
    out.push(0);
    if negative {
        for byte in &mut out[start..] {
            *byte = !*byte;
        }
    }
    Ok(())
}

fn encode_exponent(exponent: i64, out: &mut Vec<u8>) {
    if let Ok(small) = u8::try_from(exponent)
        && small <= VARINT_SMALL_MAX
    {
        out.push(VARINT_ZERO + small);
        return;
    }
    let width = if exponent < 0 { !exponent } else { exponent }.cast_unsigned();
    // A signed 64-bit exponent needs one to eight payload bytes.
    #[allow(clippy::cast_possible_truncation)]
    let len = width.bit_width().div_ceil(8).max(1) as u8;
    let header =
        if exponent < 0 { VARINT_ZERO - len } else { VARINT_ZERO + VARINT_SMALL_MAX + len };
    out.push(header);
    out.extend_from_slice(&exponent.to_be_bytes()[8 - usize::from(len)..]);
}
