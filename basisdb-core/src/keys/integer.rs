//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use super::InvalidKey;

const ZERO: u8 = 0x88;
const SMALL_MAX: u8 = 109;
const LAST_SMALL: u8 = ZERO + SMALL_MAX;

pub(super) fn append(n: i64, out: &mut Vec<u8>) {
    if (0..=i64::from(SMALL_MAX)).contains(&n) {
        out.push(ZERO + n.to_le_bytes()[0]);
        return;
    }
    let sign = if n < 0 { 255 } else { 0 };
    let bytes = n.to_be_bytes();
    let start = bytes.iter().take(7).take_while(|&&byte| byte == sign).count();
    let len = 8_u8 - u8::try_from(start).unwrap_or(7);
    out.push(if n < 0 { ZERO - len } else { LAST_SMALL + len });
    out.extend(&bytes[start..]);
}

pub(super) fn decode(input: &mut &[u8]) -> Result<i64, InvalidKey> {
    let (&header, rest) = input.split_first().ok_or(InvalidKey)?;
    if (ZERO..=LAST_SMALL).contains(&header) {
        *input = rest;
        return Ok(i64::from(header - ZERO));
    }
    let (width, sign) = if header < ZERO { (ZERO - header, 255) } else { (header - LAST_SMALL, 0) };
    if width > 8 {
        return Err(InvalidKey);
    }
    let width = usize::from(width);
    let (payload, remainder) = rest.split_at_checked(width).ok_or(InvalidKey)?;
    let mut bytes = [sign; 8];
    bytes[8 - width..].copy_from_slice(payload);
    let n = i64::from_be_bytes(bytes);
    let mut canonical = Vec::new();
    append(n, &mut canonical);
    if canonical.as_slice() != &input[..=width] {
        return Err(InvalidKey);
    }
    *input = remainder;
    Ok(n)
}
