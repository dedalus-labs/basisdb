//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! What a table is: a typed row contract stored in the KV store, or a
//! schemaless document table fed by ingest.

use std::collections::BTreeMap;

use basisdb_core::Value;
use basisdb_core::catalog::{Column, Description, Kind};

use crate::logical::LType;

/// A table whose rows live in the KV store, keyed by their primary key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDesc {
    pub name: String,
    pub id: i64,
    pub next_field: i64,
    pub columns: Vec<ColumnDesc>,
    /// Column indexes in declared primary key order.
    pub primary_key: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDesc {
    pub name: String,
    pub ty: LType,
    pub field: String,
    pub sql_type: String,
    pub not_null: bool,
}

/// How the binder sees a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableSchema {
    /// One `data` column holding each ingested JSON document.
    Documents(i64),
    Rows(TableDesc),
}

const DOCUMENT_COLUMNS: &[(&str, LType)] = &[("data", LType::Json)];

impl TableSchema {
    /// Each column's name and type, in table order.
    pub fn columns(&self) -> Vec<(String, LType)> {
        match self {
            Self::Documents(_) => {
                DOCUMENT_COLUMNS.iter().map(|(name, ty)| ((*name).to_owned(), *ty)).collect()
            }
            Self::Rows(desc) => desc.columns.iter().map(|c| (c.name.clone(), c.ty)).collect(),
        }
    }
}

impl TableDesc {
    /// The durable dialect-neutral description of this SQL table.
    pub fn description(&self) -> Description {
        Description {
            kind: Kind::Table,
            primary_key: self
                .primary_key
                .iter()
                .map(|&index| self.columns[index].field.clone())
                .collect(),
            next_field: self.next_field,
            next_index: 1,
            columns: self
                .columns
                .iter()
                .map(|column| Column {
                    name: column.name.clone(),
                    field: column.field.clone(),
                    ty: match column.ty {
                        LType::Int => "int".into(),
                        LType::Bool => "bool".into(),
                        ty => ty.to_string(),
                    },
                    not_null: column.not_null,
                    dialect: BTreeMap::from([("sql".into(), Value::Str(column.sql_type.clone()))]),
                })
                .collect(),
            indexes: Vec::new(),
        }
    }

    pub(crate) fn from_description(
        name: &str,
        id: i64,
        description: Description,
    ) -> Result<Self, crate::rows::RowError> {
        use crate::rows::RowError;
        if !description.indexes.is_empty() {
            return Err(RowError::Unsupported("indexed table descriptions".into()));
        }
        let primary_key = description
            .primary_key
            .iter()
            .map(|field| {
                description
                    .columns
                    .iter()
                    .position(|column| &column.field == field)
                    .ok_or_else(|| RowError::Corrupt("primary key field".into()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let columns = description
            .columns
            .into_iter()
            .map(|column| {
                let ty = match column.ty.as_str() {
                    "int" | "bigint" => LType::Int,
                    "text" => LType::Text,
                    "bool" | "boolean" => LType::Bool,
                    _ => return Err(RowError::Unsupported(format!("catalog type {}", column.ty))),
                };
                let sql_type = match column.dialect.get("sql") {
                    Some(Value::Str(sql_type)) => sql_type.clone(),
                    _ => column.ty,
                };
                Ok(ColumnDesc {
                    name: column.name,
                    field: column.field,
                    ty,
                    not_null: column.not_null,
                    sql_type,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { name: name.into(), id, next_field: description.next_field, columns, primary_key })
    }
}
