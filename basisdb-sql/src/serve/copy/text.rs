//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! COPY text splits fields before interpreting escapes. In particular only
//! an unescaped, complete \N field represents SQL NULL.

use pgwire::error::PgWireResult;

use super::invalid;

/// A backslash quotes the following byte, even a physical delimiter.
fn split<'a>(input: &'a [u8], delimiters: &[u8]) -> (&'a [u8], Option<&'a [u8]>) {
    let mut pos = 0;
    while let Some(&b) = input.get(pos) {
        if delimiters.contains(&b) {
            let crlf = b == b'\r' && input.get(pos + 1) == Some(&b'\n');
            return (&input[..pos], Some(&input[pos + 1 + usize::from(crlf)..]));
        }
        pos += if b == b'\\' { 2 } else { 1 };
    }
    (input, None)
}

pub(super) fn records(mut input: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        if input.is_empty() {
            return None;
        }
        let (row, rest) = split(input, b"\n\r");
        input = rest.unwrap_or_default();
        // Some text clients send the psql terminator before CopyDone.
        if row == br"\." && input.is_empty() {
            return None;
        }
        Some(row)
    })
}

pub(super) fn fields(row: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut remaining = Some(row);
    std::iter::from_fn(move || {
        let (field, rest) = split(remaining?, b"\t");
        remaining = rest;
        Some(field)
    })
}

pub(super) fn decode(field: &[u8]) -> PgWireResult<Option<String>> {
    if field == br"\N" {
        return Ok(None);
    }
    let mut bytes = Vec::with_capacity(field.len());
    let mut tail = field;
    while let Some((&b, rest)) = tail.split_first() {
        tail = rest;
        if b != b'\\' {
            bytes.push(b);
            continue;
        }
        let Some((&escaped, rest)) = tail.split_first() else {
            return Err(invalid("22P04", "incomplete escape in COPY input"));
        };
        tail = rest;
        bytes.push(match escaped {
            b'b' => 8,
            b'f' => 12,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'v' => 11,
            b'0'..=b'7' => digits(&mut tail, escaped - b'0', 8),
            b'x' if tail.first().is_some_and(u8::is_ascii_hexdigit) => digits(&mut tail, 0, 16),
            other => other,
        });
    }
    if bytes.contains(&0) {
        return Err(invalid("22021", "COPY text contains a zero byte"));
    }
    String::from_utf8(bytes).map(Some).map_err(|_| invalid("22021", "invalid UTF-8 in COPY input"))
}

/// COPY consumes at most two further digits, keeping the low byte.
fn digits(input: &mut &[u8], mut value: u8, radix: u8) -> u8 {
    for _ in 0..2 {
        let Some((&next, rest)) = input.split_first() else { break };
        let Some(digit) = char::from(next).to_digit(u32::from(radix)) else { break };
        value = value.wrapping_mul(radix).wrapping_add(digit.to_le_bytes()[0]);
        *input = rest;
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invariant_escaped_delimiters_are_data() -> PgWireResult<()> {
        let raw = b"one\\\ttwo\t\\N\t\\\\N\t\r\n\\303\\xa9\\n\n";
        let mut rows = records(raw);
        let mut row = fields(rows.next().ok_or_else(|| invalid("XX000", "missing first record"))?);
        let mut next = || decode(row.next().ok_or_else(|| invalid("XX000", "missing field"))?);
        assert_eq!(next()?.as_deref(), Some("one\ttwo"));
        assert_eq!(next()?, None);
        assert_eq!(next()?.as_deref(), Some(r"\N"));
        assert_eq!(next()?.as_deref(), Some(""));
        assert_eq!(row.next(), None);
        assert_eq!(decode(rows.next().unwrap_or_default())?.as_deref(), Some("é\n"));
        assert_eq!(rows.next(), None);
        Ok(())
    }
}
