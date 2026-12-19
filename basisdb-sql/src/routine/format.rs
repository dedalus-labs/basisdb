//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar-to-text conversion for both FORMAT and assignment to text variables.

use crate::logical::{LExpr, LType};
use crate::rows::RowError;
use crate::{SqlError, settings, temporal};
use basisdb_mvcc::Value;

pub(crate) fn text(value: &Value, ty: LType) -> Result<String, RowError> {
    let session = settings::current();
    let ty = ty.base();
    Ok(match (value, ty) {
        (Value::Str(text), _) => text.clone(),
        (Value::Float(number), _) => crate::float::text(number.get(), ty)?,
        (Value::Bool(b), _) => {
            if *b {
                "t".into()
            } else {
                "f".into()
            }
        }
        (Value::Int(n), LType::Date) => {
            temporal::format_date_with(*n, session.style, session.order)
        }
        (Value::Int(n), LType::Time(_)) => temporal::format_time(*n),
        (Value::Int(n), LType::Timestamp | LType::Timestamptz) => {
            let zone = (ty == LType::Timestamptz).then_some(session.zone.as_str());
            temporal::format_timestamp_with(*n, session.style, session.order, zone)
                .map_err(SqlError::from)?
        }
        (Value::Int(n), ty) if ty.is_integer() || ty == LType::Oid => n.to_string(),
        (Value::Bytes(raw), LType::Interval) => {
            crate::interval::Interval::decode(raw)?.format(session.intervals)
        }
        (Value::Bytes(raw), LType::Bytea) => format!("\\x{}", hex::encode(raw)),
        _ => return Err(RowError::Unsupported(format!("text output for {ty}"))),
    })
}

pub(crate) fn quote(text: &str) -> String {
    let quoted = text.replace('\'', "''");
    if quoted.contains('\\') {
        format!("E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}

pub(crate) fn format(args: &[LExpr], values: &[Value]) -> Result<Value, RowError> {
    let Some(Value::Str(pattern)) = values.first() else {
        return Ok(Value::Null);
    };
    let mut output = String::new();
    let mut bindings = args.iter().zip(values).skip(1);
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            output.push(c);
            continue;
        }
        match chars.next() {
            Some('%') => output.push('%'),
            Some(kind @ ('s' | 'L')) => {
                let (arg, value) = bindings
                    .next()
                    .ok_or_else(|| SqlError::from(super::Error::MissingFormatArgument))?;
                if *value == Value::Null {
                    if kind == 'L' {
                        output.push_str("NULL");
                    }
                } else {
                    let value = text(value, arg.ty())?;
                    if kind == 'L' {
                        output.push_str(&quote(&value));
                    } else {
                        output.push_str(&value);
                    }
                }
            }
            _ => return Err(RowError::Unsupported("this format specifier".into())),
        }
    }
    Ok(Value::Str(output))
}
