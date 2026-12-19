//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! What a table is: a typed row contract stored in the KV store, or a
//! schemaless document table fed by ingest.

use serde::{Deserialize, Serialize};

pub mod pg;
mod width;

use crate::error::SqlError;
use crate::logical::LType;

impl LType {
    /// All integer widths share a signed 64-bit core value. Check the SQL
    /// width before a write or an arithmetic result leaves the row engine.
    pub(crate) fn check_integer(self, value: i64) -> Result<(), SqlError> {
        let (min, max) = match self {
            Self::Int2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            Self::Int4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            _ => return Ok(()),
        };
        if !width::fits_integer(value, min, max) {
            return Err(SqlError::IntegerRange(self));
        }
        Ok(())
    }
}

/// Parse the unsigned magnitude before applying the sign, so `i64::MIN`
/// and malformed digits at the signed boundary remain distinguishable.
pub(crate) fn integer_text(text: &str, ty: LType) -> Result<i64, SqlError> {
    let value = parse_integer(text, ty).and_then(|n| ty.check_integer(n).map(|()| n));
    value.map_err(|err| match err {
        SqlError::IntegerRange(_) => SqlError::IntegerInput { text: text.into(), ty },
        SqlError::InvalidText(_) => SqlError::Input { text: text.into(), ty },
        err => err,
    })
}

fn parse_integer(text: &str, ty: LType) -> Result<i64, SqlError> {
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

impl TableDesc {
    /// The primary index has the same name in the catalog and on a conflict.
    pub(crate) fn primary_index_name(&self) -> String {
        format!("{}_pkey", self.name)
    }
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
    /// A stored expression that can only refer to non-generated columns.
    Generated(String),
    /// Allocate a sequence value before writing the row.
    Identity,
    /// Use the transaction start time.
    Now,
    /// Copy the declared string.
    Text(String),
    /// Decoded B/X literal. Its declared input type survives VARBIT coercion.
    Bit(String),
}

/// How the binder sees a table.
#[derive(Debug, Clone, PartialEq)]
pub enum TableSchema {
    /// One `data` column holding each ingested JSON document.
    Documents,
    Rows(TableDesc),
    /// One lexically scoped, read-only query result.
    Common(std::sync::Arc<crate::logical::Logical>),
}

const DOCUMENT_COLUMNS: &[(&str, LType)] = &[("data", LType::Json)];

impl TableSchema {
    /// Each column's name and type, in table order.
    pub fn columns(&self) -> Vec<(String, LType)> {
        match self {
            Self::Common(plan) => {
                plan.columns().iter().map(|(name, e)| (name.clone(), e.ty())).collect()
            }
            Self::Documents => {
                DOCUMENT_COLUMNS.iter().map(|(name, ty)| ((*name).to_owned(), *ty)).collect()
            }
            Self::Rows(desc) => {
                desc.columns.iter().map(|c| (c.name.clone(), c.ty.base())).collect()
            }
        }
    }
}
