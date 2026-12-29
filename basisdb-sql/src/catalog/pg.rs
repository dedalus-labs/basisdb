//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Read-only PostgreSQL catalog relations. The binder sees fixed schemas.
//! Execution lazily projects table and index metadata from its own KV plan.

mod cluster;
mod functions;
mod objects;
pub(crate) mod oid;
mod schema;
mod types;

use basisdb_mvcc::Value::{self, Bool, Int, Null, Str};
use sqlparser::ast::{ObjectName, ObjectNamePart::Identifier};

use crate::bind::ident_name;
use crate::logical::LType;
use crate::rows::RowError;
use crate::write::Plan;
pub use functions::Builtin;
use objects::Objects;
pub(crate) use objects::{identifier, lookup_sequence};

type Columns = &'static [(&'static str, LType)];
type Rows = Vec<Vec<Value>>;

// PostgreSQL assigns a fixed namespace OID to public.
const PUBLIC: i64 = 2200;
const CATALOG: i64 = 11;

// A single authenticated role owns the current database.
const OWNER: i64 = 10;

pub(crate) fn name(name: &ObjectName) -> Option<String> {
    match name.0.as_slice() {
        [Identifier(id)] => Some(ident_name(id)),
        [Identifier(schema), Identifier(id)] if ident_name(schema) == "pg_catalog" => {
            Some(ident_name(id))
        }
        _ => None,
    }
}

pub(crate) fn relation(path: &ObjectName) -> Option<(String, Columns)> {
    let name = match path.0.as_slice() {
        [Identifier(s), Identifier(n)] if ident_name(s) == "information_schema" => {
            format!("information_schema.{}", ident_name(n))
        }
        _ => name(path)?,
    };
    let schema = columns(&name)?;
    Some((name, schema))
}

pub(crate) fn columns(table: &str) -> Option<Columns> {
    schema::lookup(table).map(|relation| relation.columns)
}

#[derive(Default)]
pub(crate) struct Snapshot {
    objects: Option<Objects>,
}

impl Snapshot {
    pub(crate) fn scan(&mut self, plan: &mut Plan<'_>, table: &str) -> Result<Rows, RowError> {
        let relation =
            schema::lookup(table).ok_or_else(|| RowError::UndefinedTable(table.to_owned()))?;
        if relation.empty {
            return Ok(vec![]);
        }
        let mut rows = if let Some(rows) = cluster::rows(table, plan)? {
            rows
        } else {
            let objects = match &self.objects {
                Some(objects) => objects,
                None => self.objects.insert(Objects::load(plan)?),
            };
            objects.rows(table)?
        };
        for row in &mut rows {
            if let Some(id) = relation.oid {
                row.push(Int(id));
            }
            if row.len() != relation.columns.len() {
                return Err(RowError::Corrupt(format!("catalog row width for {table}")));
            }
        }
        Ok(rows)
    }
}
