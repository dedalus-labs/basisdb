//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The common description gate for mutations of authoritative dataset rows.

use std::collections::BTreeMap;

use thiserror::Error;

use crate::Value;
use crate::catalog::{self, Description, Kind};
use crate::keys::InvalidKey;
use crate::txn::Op;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WriteError {
    #[error("invalid value for column {0}")]
    Type(String),
    #[error("null value for column {0}")]
    Null(String),
    #[error("invalid row shape")]
    Shape,
    #[error("writing through this description is unsupported")]
    Unsupported,
    #[error(transparent)]
    Key(#[from] InvalidKey),
}

/// Validate and encode a row; the caller supplies the snapshot compares and
/// a generated 128-bit ID for a dataset without a declared primary key.
pub fn put_row(
    id: i64,
    description: &Description,
    value: Value,
    generated: Option<&Value>,
) -> Result<Op, WriteError> {
    if !description.indexes.is_empty() {
        return Err(WriteError::Unsupported);
    }
    let Value::Map(fields) = value else { return Err(WriteError::Shape) };
    let fields = match description.kind {
        Kind::Documents => fields,
        Kind::Table => validate_columns(description, fields)?,
    };
    let key = if description.primary_key.is_empty() {
        let generated = generated.ok_or(WriteError::Shape)?;
        if !matches!(generated, Value::Bytes(bytes) if bytes.len() == 16) {
            return Err(WriteError::Shape);
        }
        catalog::row(id, [generated])?
    } else {
        let values = description
            .primary_key
            .iter()
            .map(|name| fields.get(name).ok_or(WriteError::Shape))
            .collect::<Result<Vec<_>, _>>()?;
        catalog::row(id, values)?
    };
    Ok(Op::Put { key, value: Value::Map(fields) })
}

fn validate_columns(
    description: &Description,
    mut fields: BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>, WriteError> {
    let mut stored = BTreeMap::new();
    for column in &description.columns {
        match fields.remove(&column.field) {
            None | Some(Value::Null) if column.not_null => {
                return Err(WriteError::Null(column.name.clone()));
            }
            None | Some(Value::Null) => {}
            Some(value) => {
                if !matches!(
                    (column.ty.as_str(), &value),
                    ("int", Value::Int(_)) | ("bool", Value::Bool(_)) | ("text", Value::Str(_))
                ) {
                    return Err(WriteError::Type(column.name.clone()));
                }
                stored.insert(column.field.clone(), value);
            }
        }
    }
    if !fields.is_empty() {
        return Err(WriteError::Shape);
    }
    Ok(stored)
}

/// Lower removal of a row whose old identity was read at the write snapshot.
pub fn delete_row(id: i64, description: &Description, key: &[u8]) -> Result<Op, WriteError> {
    if !description.indexes.is_empty() {
        return Err(WriteError::Unsupported);
    }
    let prefix = catalog::row_prefix(id);
    if key.len() <= prefix.len() || !key.starts_with(&prefix) {
        return Err(WriteError::Shape);
    }
    Ok(Op::DeleteRange { keys: crate::keys::single(key.to_vec()) })
}
