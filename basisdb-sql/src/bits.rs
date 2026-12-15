//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL bit strings. A canonical string of ASCII binary digits sorts in bit
//! order in the row engine. Only the input boundary interprets radix prefixes.

mod bind;
mod eval;

pub(crate) use bind::bind;

use sqlparser::ast::{DataType, Value};

use crate::logical::LType;

/// Bound bytes before expansion into ASCII. Each result byte holds one bit.
const MAX_BITS: usize = 1 << 20;

/// PostgreSQL limits a BIT typmod to `MaxAttrSize` (10 MiB) in bits.
pub(crate) const MAX_WIDTH: u32 = 83_886_080;

/// A PostgreSQL bit-string operation on scalar inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitOp {
    /// Implicit coercion, which never loses bits.
    Assign(LType),
    /// Explicit conversion, which may truncate or pad.
    Cast(LType),
    Concat,
    And,
    Or,
    Xor,
    Not,
    ShiftLeft,
    ShiftRight,
    Length,
    Position,
    Substring,
    Get,
    Set,
    Overlay,
    Count,
    Repeat,
}

impl BitOp {
    /// Operators strip declared length constraints from their results.
    pub fn ty(self) -> LType {
        match self {
            Self::Assign(ty) | Self::Cast(ty) => ty,
            Self::Concat => LType::VarBit(None),
            Self::Length | Self::Position | Self::Get => LType::Int4,
            Self::Count => LType::Int,
            Self::Repeat => LType::Text,
            _ => LType::Bit(None),
        }
    }
}

/// Validation failures preserve the SQLSTATE of the corresponding operation.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BitError {
    #[error("\"{digit}\" is not a valid {radix} digit")]
    Digit { digit: char, radix: &'static str },
    #[error("length for type {0} must be at least 1")]
    ZeroWidth(&'static str),
    #[error("length for type {0} cannot exceed {MAX_WIDTH}")]
    InvalidWidth(&'static str),
    #[error("bit string length {actual} does not match type bit({required})")]
    Width { actual: usize, required: u32 },
    #[error("bit string too long for type bit varying({0})")]
    TooLong(u32),
    #[error("cannot {0} bit strings of different sizes")]
    Mismatch(&'static str),
    #[error("bit index {index} out of valid range (0..{last})")]
    Index { index: i64, last: i64 },
    #[error("new bit must be 0 or 1")]
    InvalidBit,
    #[error("negative substring length not allowed")]
    NegativeLength,
    #[error("integer out of range")]
    Overflow,
    #[error("bit string operation exceeds the limit of {MAX_BITS} bytes")]
    Limit,
    #[error("invalid operands for bit operation")]
    InvalidOperands,
}

impl BitError {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Digit { .. } => "22P02",
            Self::ZeroWidth(_) | Self::InvalidWidth(_) | Self::InvalidBit => "22023",
            Self::Width { .. } | Self::Mismatch(_) => "22026",
            Self::TooLong(_) => "22001",
            Self::Index { .. } => "2202E",
            Self::NegativeLength => "22011",
            Self::Overflow => "22003",
            Self::Limit => "54000",
            Self::InvalidOperands => "XX000",
        }
    }
}

/// SQL declares a bare BIT as BIT(1), but a bare VARBIT has no typmod.
pub(crate) fn data_type(data: &DataType) -> Option<Result<LType, BitError>> {
    let (name, width) = match data {
        DataType::Bit(width) => ("bit", Some(width.unwrap_or(1))),
        DataType::VarBit(width) | DataType::BitVarying(width) => ("varbit", *width),
        _ => return None,
    };
    Some(match width {
        None => Ok(LType::VarBit(None)),
        Some(0) => Err(BitError::ZeroWidth(name)),
        Some(n) if n > u64::from(MAX_WIDTH) => Err(BitError::InvalidWidth(name)),
        Some(n) => u32::try_from(n)
            .map_err(|_| BitError::Limit)
            .map(|n| if name == "bit" { LType::Bit(Some(n)) } else { LType::VarBit(Some(n)) }),
    })
}

/// Decode only SQL bit literals. The leading digit of their body is never a prefix.
pub(crate) fn literal(value: &Value) -> Option<Result<String, BitError>> {
    match value {
        Value::SingleQuotedByteStringLiteral(s) => Some(decode(s, false)),
        Value::HexStringLiteral(s) => Some(decode(s, true)),
        _ => None,
    }
}

fn split(text: &str) -> (&str, bool) {
    match text.as_bytes().first() {
        Some(b'X' | b'x') => (&text[1..], true),
        Some(b'B' | b'b') => (&text[1..], false),
        _ => (text, false),
    }
}

/// PostgreSQL checks an implicit assignment's width before checking digits.
pub(crate) fn input(text: &str, ty: LType) -> Result<String, BitError> {
    let (body, hex) = split(text);
    let actual = size(body, hex)?;
    match ty {
        LType::Bit(Some(required)) if actual != required as usize => {
            Err(BitError::Width { actual, required })
        }
        LType::VarBit(Some(limit)) if actual > limit as usize => Err(BitError::TooLong(limit)),
        LType::Bit(_) | LType::VarBit(_) => decode(body, hex),
        _ => Err(BitError::InvalidOperands),
    }
}

/// Explicit casts keep the high bits. Only fixed-width targets pad on the right.
pub(crate) fn cast(text: &str, ty: LType) -> Result<String, BitError> {
    let (body, hex) = split(text);
    let mut bits = decode(body, hex)?;
    match ty {
        LType::Bit(Some(n)) if n as usize > MAX_BITS => return Err(BitError::Limit),
        LType::Bit(Some(n)) if n as usize > bits.len() => {
            bits.extend(std::iter::repeat_n('0', n as usize - bits.len()));
        }
        LType::Bit(Some(n)) | LType::VarBit(Some(n)) => bits.truncate(n as usize),
        LType::Bit(None) | LType::VarBit(None) => {}
        _ => return Err(BitError::InvalidOperands),
    }
    Ok(bits)
}

fn size(body: &str, hex: bool) -> Result<usize, BitError> {
    body.len()
        .checked_mul(if hex { 4 } else { 1 })
        .filter(|n| *n <= MAX_BITS)
        .ok_or(BitError::Limit)
}

fn decode(body: &str, hex: bool) -> Result<String, BitError> {
    let len = size(body, hex)?;
    if !hex {
        if let Some(digit) = body.chars().find(|ch| !matches!(ch, '0' | '1')) {
            return Err(BitError::Digit { digit, radix: "binary" });
        }
        return Ok(body.to_owned());
    }
    let mut result = String::with_capacity(len);
    for digit in body.chars() {
        let n = digit.to_digit(16).ok_or(BitError::Digit { digit, radix: "hexadecimal" })?;
        result.extend((0..4).rev().map(|i| if n & (1 << i) == 0 { '0' } else { '1' }));
    }
    Ok(result)
}
