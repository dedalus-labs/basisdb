//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! OIDs occupy four unsigned bytes. PostgreSQL interprets int2/int4 casts
//! by sign extension and bit representation, while int8 is range checked.

use crate::SqlError;
use crate::logical::LType;

pub(crate) fn cast(value: i64, source: LType) -> Result<u32, SqlError> {
    match source {
        LType::Int2 | LType::Int4 => {
            i32::try_from(value).map(i32::cast_unsigned).map_err(|_| SqlError::OidRange)
        }
        _ => u32::try_from(value).map_err(|_| SqlError::OidRange),
    }
}

pub(crate) fn parse(text: &str) -> Result<u32, SqlError> {
    let invalid = || SqlError::Input { ty: LType::Oid, text: text.to_owned() };
    let range = || SqlError::IntegerInput { text: text.to_owned(), ty: LType::Oid };
    let input = text.trim_ascii();
    let digits = input.strip_prefix(['+', '-']).unwrap_or(input);
    let (digits, radix) = match digits.as_bytes() {
        [b'0', b'x' | b'X', ..] => (&digits[2..], 16),
        [b'0', _, ..] => (digits, 8),
        _ => (digits, 10),
    };
    if digits.starts_with(['+', '-']) {
        return Err(invalid());
    }
    let magnitude = u32::from_str_radix(digits, radix).map_err(|e| match e.kind() {
        std::num::IntErrorKind::PosOverflow => range(),
        _ => invalid(),
    })?;
    if input.starts_with('-') {
        return cast(-i64::from(magnitude), LType::Int4).map_err(|_| range());
    }
    Ok(magnitude)
}
