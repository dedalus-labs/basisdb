//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Where SQL tables live in the keyspace.
//!
//! Everything sits under `sql/`, so one range holds a table, its rows and its
//! description, and one transaction can check and change them together:
//!
//! - `sql/c/<table>`: the table's description.
//! - `sql/r/<table>\0<key>`: one row, by its encoded primary key.
//!
//! Primary keys encode so byte order is value order.

use std::collections::BTreeMap;
use std::ops::Bound;

use basisdb_mvcc::{KeyRange, Value};

use crate::catalog::{ColumnDefault, ColumnDesc, TableDesc};
use crate::logical::LType;
use crate::rows::RowError;

pub(super) const PREFIX: &[u8] = b"sql/";
pub(super) const END: &[u8] = b"sql0";
const DESCRIPTORS: &[u8] = b"sql/c/";
const ROWS: &[u8] = b"sql/r/";
const INT: u8 = 0x01;
const TEXT: u8 = 0x02;
const FLOAT: u8 = 0x03;
const INTERVAL: u8 = 0x04;

/// Every key SQL writes: `[sql/, sql0)`, since `0` follows `/`.
pub fn all() -> KeyRange {
    (Bound::Included(PREFIX.to_vec()), Bound::Excluded(END.to_vec()))
}

pub(crate) fn descriptors() -> KeyRange {
    basisdb_mvcc::txn::prefix_range(DESCRIPTORS.to_vec())
}

pub fn descriptor(table: &str) -> Vec<u8> {
    [DESCRIPTORS, table.as_bytes()].concat()
}

/// Exactly one key.
pub fn single(key: Vec<u8>) -> KeyRange {
    (Bound::Included(key.clone()), Bound::Included(key))
}

/// Every row key of `table`. A table name holds no NUL, so `\0` ends it.
pub fn rows(table: &str) -> KeyRange {
    let start = [ROWS, table.as_bytes(), &[0x00]].concat();
    let end = [ROWS, table.as_bytes(), &[0x01]].concat();
    (Bound::Included(start), Bound::Excluded(end))
}

/// The key of the row whose primary key is `key`.
///
/// Integers flip their sign bit and go big-endian. Text escapes NUL as
/// `00 FF` and ends with `00 01`, which sorts below any escaped byte.
pub fn row(table: &str, key: &Value) -> Result<Vec<u8>, RowError> {
    row_prefix(table, [key])
}

/// Encoded key of a primary-key prefix. One column gives the original row
/// format. Each component is self-delimiting, so ("ab","c") and ("a","bc") differ.
pub(crate) fn row_prefix<'a>(
    table: &str,
    values: impl IntoIterator<Item = &'a Value>,
) -> Result<Vec<u8>, RowError> {
    let mut out = [ROWS, table.as_bytes(), &[0x00]].concat();
    for value in values {
        append_key(&mut out, value)?;
    }
    Ok(out)
}

pub(crate) fn append_key(out: &mut Vec<u8>, key: &Value) -> Result<(), RowError> {
    match key {
        Value::Int(n) => {
            out.push(INT);
            out.extend_from_slice(&(n.cast_unsigned() ^ (1 << 63)).to_be_bytes());
        }
        // INTERVAL is the only byte-valued SQL key. Equivalent calendar
        // spans share one comparison key but retain their original fields in rows.
        Value::Bytes(bytes) => {
            let span = crate::interval::Interval::decode(bytes)?.key();
            out.push(INTERVAL);
            out.extend_from_slice(&(span.cast_unsigned() ^ (1 << 127)).to_be_bytes());
        }
        Value::Float(n) => {
            out.push(FLOAT);
            out.extend_from_slice(&n.key().to_be_bytes());
        }
        Value::Str(s) => {
            out.push(TEXT);
            for &byte in s.as_bytes() {
                out.push(byte);
                if byte == 0x00 {
                    out.push(0xFF);
                }
            }
            out.extend_from_slice(&[0x00, 0x01]);
        }
        other => return Err(RowError::Unsupported(format!("a primary key of {other:?}"))),
    }
    Ok(())
}

/// A row as the store holds it: a map from column name to value, so every
/// dialect reads it field by field.
pub fn encode_row(desc: &TableDesc, row: &[Value]) -> Value {
    let fields =
        desc.columns.iter().zip(row).map(|(column, value)| (column.name.clone(), value.clone()));
    Value::Map(fields.collect())
}

/// A stored row's values in table order. A column the map lacks was added
/// after the row was written, so it reads as NULL.
pub fn decode_row(desc: &TableDesc, value: &Value) -> Result<Vec<Value>, RowError> {
    let Value::Map(fields) = value else {
        return Err(RowError::Corrupt(format!("a row stored as {value:?}")));
    };
    let row =
        desc.columns.iter().map(|column| fields.get(&column.name).cloned().unwrap_or(Value::Null));
    Ok(row.collect())
}

/// A table's description as a map, so the catalog is data every dialect and
/// tool can read.
pub fn encode_descriptor(desc: &TableDesc) -> Result<Value, RowError> {
    let names =
        desc.primary_key
            .iter()
            .map(|&index| {
                desc.columns.get(index).map(|c| Value::Str(c.name.clone())).ok_or_else(|| {
                    RowError::Corrupt(format!("{} has no column {index}", desc.name))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
    // Keep existing single-column descriptors byte-for-byte compatible.
    let primary_key = match names.as_slice() {
        [one] => one.clone(),
        _ => Value::List(names),
    };
    let columns = desc.columns.iter().map(|column| {
        let mut data = BTreeMap::from([
            (NAME.to_owned(), Value::Str(column.name.clone())),
            (TYPE.to_owned(), Value::Str(column.ty.to_string())),
            (NOT_NULL.to_owned(), Value::Bool(column.not_null)),
        ]);
        if let Some(max) = column.max_chars {
            data.insert("max_chars".into(), Value::Int(i64::from(max)));
        }
        if let Some(default) = &column.default {
            let value = match default {
                ColumnDefault::Generated(sql) => {
                    Value::Map(BTreeMap::from([("generated".into(), Value::Str(sql.clone()))]))
                }
                ColumnDefault::Identity => Value::Str("identity".into()),
                ColumnDefault::Now => Value::Str("now".into()),
                ColumnDefault::Text(t) => {
                    Value::Map(BTreeMap::from([("text".into(), Value::Str(t.clone()))]))
                }
                ColumnDefault::Bit(t) => {
                    Value::Map(BTreeMap::from([("bit".into(), Value::Str(t.clone()))]))
                }
            };
            data.insert("default".into(), value);
        }
        Value::Map(data)
    });
    Ok(Value::Map(BTreeMap::from([
        (NAME.to_owned(), Value::Str(desc.name.clone())),
        (PRIMARY_KEY.to_owned(), primary_key),
        (COLUMNS.to_owned(), Value::List(columns.collect())),
    ])))
}

pub fn decode_descriptor(value: &Value) -> Result<TableDesc, RowError> {
    let name = text(value, NAME)?;
    let Some(Value::List(entries)) = field(value, COLUMNS) else {
        return Err(RowError::Corrupt(format!("the description of {name} lists no columns")));
    };
    let mut columns = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(&Value::Bool(not_null)) = field(entry, NOT_NULL) else {
            return Err(RowError::Corrupt(format!("a column of {name} has no nullability")));
        };
        let ty = ltype(&text(entry, TYPE)?)?;
        let default = match field(entry, "default") {
            Some(v @ Value::Map(fields))
                if fields.contains_key("generated") && fields.len() == 1 =>
            {
                Some(ColumnDefault::Generated(text(v, "generated")?))
            }
            None => None,
            Some(Value::Str(s)) if s == "identity" && ty.is_integer() => {
                Some(ColumnDefault::Identity)
            }
            Some(Value::Str(s))
                if s == "now"
                    && matches!(ty, LType::Text | LType::Timestamp | LType::Timestamptz) =>
            {
                Some(ColumnDefault::Now)
            }
            Some(v @ Value::Map(_)) if matches!(ty, LType::Bit(_) | LType::VarBit(_)) => {
                let typed = field(v, "bit").is_some();
                let bits = text(v, if typed { "bit" } else { "text" })?;
                if !crate::bits::input(&bits, ty).is_ok_and(|canonical| canonical == bits) {
                    return Err(RowError::Corrupt(format!("invalid bit default in {name}")));
                }
                Some(if typed { ColumnDefault::Bit(bits) } else { ColumnDefault::Text(bits) })
            }
            Some(v @ Value::Map(_)) if ty == LType::Text => {
                Some(ColumnDefault::Text(text(v, "text")?))
            }
            Some(_) => return Err(RowError::Corrupt(format!("invalid default in {name}"))),
        };
        let max_chars = match field(entry, "max_chars") {
            None => None,
            Some(Value::Int(n)) if ty == LType::Text && (1..=10_485_760).contains(n) => {
                u32::try_from(*n).ok()
            }
            _ => return Err(RowError::Corrupt("invalid varchar length".into())),
        };
        columns.push(ColumnDesc { name: text(entry, NAME)?, ty, not_null, default, max_chars });
    }
    let keys = match field(value, PRIMARY_KEY) {
        Some(key @ Value::Str(_)) => std::slice::from_ref(key),
        Some(Value::List(keys)) => keys.as_slice(),
        _ => return Err(RowError::Corrupt(format!("invalid primary key of {name}"))),
    };
    let mut primary_key = Vec::with_capacity(keys.len());
    for key in keys {
        let Value::Str(key) = key else {
            return Err(RowError::Corrupt(format!("invalid key in {name}")));
        };
        let index = columns.iter().position(|c| &c.name == key).ok_or_else(|| {
            RowError::Corrupt(format!("{name} names the missing primary key {key}"))
        })?;
        if primary_key.contains(&index) {
            return Err(RowError::Corrupt(format!("duplicate key in {name}")));
        }
        primary_key.push(index);
    }
    Ok(TableDesc { name, columns, primary_key })
}

const NAME: &str = "name";
const TYPE: &str = "type";
const NOT_NULL: &str = "not_null";
const PRIMARY_KEY: &str = "primary_key";
const COLUMNS: &str = "columns";

/// Every column type, so a stored type name maps back to exactly one.
const TYPES: [LType; 19] = [
    LType::Date,
    LType::Oid,
    LType::Real,
    LType::Double,
    LType::Uuid,
    LType::Bit(None),
    LType::VarBit(None),
    LType::Int2,
    LType::Int4,
    LType::Bytea,
    LType::Timestamp,
    LType::Json,
    LType::Text,
    LType::Int,
    LType::Numeric,
    LType::Bool,
    LType::Timestamptz,
    LType::Interval,
    LType::Unknown,
];

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    match value {
        Value::Map(fields) => fields.get(name),
        _ => None,
    }
}

fn text(value: &Value, name: &str) -> Result<String, RowError> {
    match field(value, name) {
        Some(Value::Str(s)) => Ok(s.clone()),
        _ => Err(RowError::Corrupt(format!("a table description has no text field {name}"))),
    }
}

fn ltype(name: &str) -> Result<LType, RowError> {
    if let Some(suffix) = name.strip_prefix("timestamp(")
        && let Some((precision, zone)) = suffix.split_once(") ")
        && let Ok(digits @ 0..=6) = precision.parse::<u8>()
        && matches!(zone, "with time zone" | "without time zone")
    {
        return Ok(LType::TimestampPrecision { digits, zoned: zone == "with time zone" });
    }
    if let Some(suffix) = name.strip_prefix("time(")
        && let Some((precision, zone)) = suffix.split_once(") ")
        && let Ok(digits @ 0..=6) = precision.parse::<u8>()
        && matches!(zone, "with time zone" | "without time zone")
    {
        return Ok(if zone == "with time zone" {
            LType::Timetz(digits)
        } else {
            LType::Time(digits)
        });
    }
    for (prefix, varying) in [("bit(", false), ("bit varying(", true)] {
        if let Some(width) = name.strip_prefix(prefix).and_then(|s| s.strip_suffix(')'))
            && let Ok(bits @ 1..=crate::bits::MAX_WIDTH) = width.parse::<u32>()
        {
            return Ok(if varying { LType::VarBit(Some(bits)) } else { LType::Bit(Some(bits)) });
        }
    }
    TYPES
        .into_iter()
        .find(|ty| ty.to_string() == name)
        .ok_or_else(|| RowError::Corrupt(format!("a column has the unknown type {name}")))
}

pub(crate) fn append_ordered(out: &mut Vec<u8>, value: &Value, desc: bool) -> Result<(), RowError> {
    let from = out.len();
    if value == &Value::Null {
        out.push(0xff);
    } else {
        append_key(out, value)?;
    }
    // A complete component is prefix-free. Complementing every byte reverses
    // its order, including both the text terminator and the null sentinel.
    if desc {
        for byte in &mut out[from..] {
            *byte = !*byte;
        }
    }
    Ok(())
}

/// Recover a primary-key component from an index without decoding the value.
pub(crate) fn take_component<'a>(
    input: &mut &'a [u8],
    desc: bool,
) -> Result<std::borrow::Cow<'a, [u8]>, RowError> {
    let mask = if desc { 0xff } else { 0 };
    let bad = || RowError::Corrupt("invalid secondary index key".into());
    let size = match input.first().map(|b| *b ^ mask) {
        Some(INT | FLOAT) => 9,
        Some(INTERVAL) => 17,
        Some(TEXT) => {
            let mut pos = 1;
            loop {
                let rest = input.get(pos..).ok_or_else(bad)?;
                let zero = rest.iter().position(|b| *b == mask).ok_or_else(bad)?;
                pos += zero + 2;
                match input.get(pos - 1).map(|b| *b ^ mask) {
                    Some(1) => break pos,
                    Some(0xff) => {}
                    _ => return Err(bad()),
                }
            }
        }
        Some(0xff) => 1,
        _ => return Err(bad()),
    };
    let (component, remaining) = input.split_at_checked(size).ok_or_else(bad)?;
    *input = remaining;
    Ok(if desc {
        std::borrow::Cow::Owned(component.iter().map(|b| !b).collect())
    } else {
        std::borrow::Cow::Borrowed(component)
    })
}
