//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! What a table is: a typed row contract stored in the KV store, or a
//! schemaless document table fed by ingest.

use serde::{Deserialize, Serialize};

mod width;

use crate::error::SqlError;
use crate::logical::LType;
use crate::rows::RowError;

impl LType {
    /// All integer widths share a signed 64-bit core value. Check the SQL
    /// width before a write or an arithmetic result leaves the row engine.
    pub(crate) fn check_integer(self, value: i64) -> Result<(), RowError> {
        let (min, max) = match self {
            Self::Int2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            Self::Int4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            _ => return Ok(()),
        };
        if !width::fits_integer(value, min, max) {
            return Err(SqlError::IntegerRange(self).into());
        }
        Ok(())
    }
}

/// Parse the unsigned magnitude before applying the sign, so `i64::MIN`
/// and malformed digits at the signed boundary remain distinguishable.
pub(crate) fn integer_text(text: &str, ty: LType) -> Result<i64, SqlError> {
    let text = text.trim_ascii();
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (radix, digits) = match digits.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, &digits[2..]),
        [b'0', b'o' | b'O', ..] => (8, &digits[2..]),
        [b'0', b'b' | b'B', ..] => (2, &digits[2..]),
        _ => (10, digits),
    };
    if radix == 10 && digits.starts_with('_') || digits.ends_with('_') || digits.contains("__") {
        return Err(SqlError::InvalidText(ty));
    }
    let cleaned;
    let digits = if digits.contains('_') {
        cleaned = digits.replace('_', "");
        cleaned.as_str()
    } else {
        digits
    };
    if digits.starts_with(['+', '-']) {
        return Err(SqlError::InvalidText(ty));
    }
    let magnitude = u64::from_str_radix(digits, radix).map_err(|e| match e.kind() {
        std::num::IntErrorKind::PosOverflow => SqlError::IntegerRange(ty),
        _ => SqlError::InvalidText(ty),
    })?;
    let n = i128::from(magnitude);
    i64::try_from(if text.starts_with('-') { -n } else { n })
        .map_err(|_| SqlError::IntegerRange(ty))
}

/// A table whose rows live in the KV store, keyed by their primary key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDesc {
    pub name: String,
    pub columns: Vec<ColumnDesc>,
    /// Column positions in declared key order. An empty key uses a hidden UUID.
    pub primary_key: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDesc {
    pub name: String,
    pub ty: LType,
    pub not_null: bool,
    #[serde(default)]
    /// The expression applied when a write omits this column.
    pub default: Option<ColumnDefault>,
    #[serde(default)]
    /// The declared character limit for variable-length text.
    pub max_chars: Option<u32>,
}

/// A stored default that is evaluated on each insert.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnDefault {
    /// Allocate a sequence value before writing the row.
    Identity,
    /// Use the transaction start time.
    Now,
    /// Copy the declared string.
    Text(String),
}

/// How the binder sees a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableSchema {
    /// One `data` column holding each ingested JSON document.
    Documents,
    Rows(TableDesc),
}

const DOCUMENT_COLUMNS: &[(&str, LType)] = &[("data", LType::Json)];

impl TableSchema {
    /// Each column's name and type, in table order.
    pub fn columns(&self) -> Vec<(String, LType)> {
        match self {
            Self::Documents => {
                DOCUMENT_COLUMNS.iter().map(|(name, ty)| ((*name).to_owned(), *ty)).collect()
            }
            Self::Rows(desc) => desc.columns.iter().map(|c| (c.name.clone(), c.ty)).collect(),
        }
    }
}
