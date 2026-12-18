//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The binary form of a document value: a tag byte, then its contents.

use std::collections::BTreeMap;

use basisdb_mvcc::{Decimal, OrderedF64, Value};

use crate::codec::{Reader, put_bytes, put_varint};
use crate::error::Corruption;

/// Documents arrive as JSON, which the API parses at most 128 levels deep.
const MAX_DEPTH: usize = 256;

pub(crate) fn encode(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.push(0),
        Value::Bool(flag) => out.extend_from_slice(&[1, u8::from(*flag)]),
        Value::Int(number) => {
            out.push(2);
            out.extend_from_slice(&number.to_be_bytes());
        }
        Value::Float(number) => {
            out.push(3);
            out.extend_from_slice(&number.get().to_bits().to_be_bytes());
        }
        Value::Str(text) => {
            out.push(4);
            put_bytes(out, text.as_bytes());
        }
        Value::Bytes(bytes) => {
            out.push(5);
            put_bytes(out, bytes);
        }
        Value::List(items) => {
            out.push(6);
            put_varint(out, items.len() as u64);
            for item in items {
                encode(out, item);
            }
        }
        Value::Decimal(decimal) => {
            out.push(8);
            out.extend_from_slice(&decimal.scale().to_be_bytes());
            put_bytes(out, decimal.coefficient().as_bytes());
        }
        Value::Map(fields) => {
            out.push(7);
            put_varint(out, fields.len() as u64);
            for (name, field) in fields {
                put_bytes(out, name.as_bytes());
                encode(out, field);
            }
        }
    }
}

pub(crate) fn decode(reader: &mut Reader<'_>) -> Result<Value, Corruption> {
    decode_at(reader, 0)
}

fn decode_at(reader: &mut Reader<'_>, depth: usize) -> Result<Value, Corruption> {
    if depth > MAX_DEPTH {
        return Err(Corruption::Depth(MAX_DEPTH));
    }
    Ok(match reader.byte("document tag")? {
        0 => Value::Null,
        1 => Value::Bool(reader.byte("bool")? != 0),
        2 => Value::Int(i64::from_be_bytes(reader.u64("int")?.to_be_bytes())),
        3 => Value::Float(OrderedF64::new(f64::from_bits(reader.u64("float")?))),
        4 => Value::Str(text(reader)?),
        5 => Value::Bytes(reader.bytes("bytes")?.to_vec()),
        6 => {
            let len = reader.length()?;
            let items = (0..len).map(|_| decode_at(reader, depth + 1));
            Value::List(items.collect::<Result<_, _>>()?)
        }
        7 => {
            let len = reader.length()?;
            let mut fields = BTreeMap::new();
            for _ in 0..len {
                let name = text(reader)?;
                fields.insert(name, decode_at(reader, depth + 1)?);
            }
            Value::Map(fields)
        }
        8 => {
            let scale = reader.u64("decimal scale")?.cast_signed();
            Value::Decimal(Decimal::new(text(reader)?, scale).map_err(Corruption::Decimal)?)
        }
        other => return Err(Corruption::Tag { what: "document", found: other }),
    })
}

fn text(reader: &mut Reader<'_>) -> Result<String, Corruption> {
    let bytes = reader.bytes("string")?;
    String::from_utf8(bytes.to_vec()).map_err(|_| Corruption::Utf8)
}

#[cfg(test)]
mod tests {
    use super::{Corruption, Decimal, Reader, Value, decode, encode};

    #[test]
    fn document_tags_only_append() -> Result<(), Corruption> {
        let original: [&[u8]; 8] = [
            &[0],
            &[1, 1],
            &[2, 0, 0, 0, 0, 0, 0, 0, 42],
            &[3, 128, 0, 0, 0, 0, 0, 0, 0],
            &[4, 1, b'x'],
            &[5, 1, 255],
            &[6, 1, 0],
            &[7, 0],
        ];
        for bytes in original {
            let mut encoded = Vec::new();
            encode(&mut encoded, &decode(&mut Reader::new(bytes))?);
            assert_eq!(encoded, bytes);
        }
        let bytes = [8, 0, 0, 0, 0, 0, 0, 0, 2, 3, b'1', b'0', b'0'];
        let decimal = Value::Decimal(Decimal::new("100".into(), 2).map_err(Corruption::Decimal)?);
        assert_eq!(decode(&mut Reader::new(&bytes))?, decimal);
        let mut encoded = Vec::new();
        encode(&mut encoded, &decimal);
        assert_eq!(encoded, bytes);
        assert!(matches!(
            decode(&mut Reader::new(&bytes[..bytes.len() - 1])),
            Err(Corruption::Truncated { .. })
        ));
        let invalid = [8, 0, 0, 0, 0, 0, 0, 0, 0, 1, b'x'];
        assert!(matches!(decode(&mut Reader::new(&invalid)), Err(Corruption::Decimal(_))));
        Ok(())
    }
}
