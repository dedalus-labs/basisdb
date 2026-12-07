//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL rows map stable field identifiers to values.

use basisdb_core::Value;
use basisdb_core::catalog;

use crate::catalog::TableDesc;
use crate::rows::RowError;

pub use basisdb_core::catalog::rows;
pub use basisdb_core::keys::single;

/// The key of a row whose identity is known.
pub fn row(id: i64, values: &[Value]) -> Result<Vec<u8>, RowError> {
    catalog::row(id, values).map_err(|error| RowError::Unsupported(error.to_string()))
}

/// Map a row from binder column order to durable field identifiers.
pub fn encode_row(desc: &TableDesc, row: &[Value]) -> Value {
    Value::Map(
        desc.columns
            .iter()
            .zip(row)
            .filter(|(_, value)| **value != Value::Null)
            .map(|(column, value)| (column.field.clone(), value.clone()))
            .collect(),
    )
}

/// Read stored field identifiers in binder column order.
pub fn decode_row(desc: &TableDesc, value: &Value) -> Result<Vec<Value>, RowError> {
    let Value::Map(fields) = value else {
        return Err(RowError::Corrupt("row is not a map".into()));
    };
    Ok(desc
        .columns
        .iter()
        .map(|column| fields.get(&column.field).cloned().unwrap_or(Value::Null))
        .collect())
}
