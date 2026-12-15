//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Read-only PostgreSQL catalog relations. The binder sees fixed schemas.
//! Execution lazily projects table and index metadata from its own KV plan.

mod functions;
mod objects;
pub(crate) mod oid;
mod types;

use basisdb_mvcc::Value::{self, Bool, Int, Null, Str};
use sqlparser::ast::{ObjectName, ObjectNamePart::Identifier};

use crate::bind::ident_name;
use crate::logical::LType;
use crate::rows::RowError;
use crate::write::Plan;
pub use functions::Builtin;
use objects::Objects;
pub(crate) use objects::identifier;

type Columns = &'static [(&'static str, LType)];
type Rows = Vec<Vec<Value>>;

// PostgreSQL assigns a fixed namespace OID to public.
const PUBLIC: i64 = 2200;
const CATALOG: i64 = 11;

// Fixed catalog identifiers from PostgreSQL 19 src/include/catalog/pg_*.h
// CATALOG declarations. Views have no fixed bootstrap relation identifier.
const RELATIONS: &[(i64, &str)] = &[
    (1247, "pg_type"),
    (1249, "pg_attribute"),
    (1259, "pg_class"),
    (2601, "pg_am"),
    (2604, "pg_attrdef"),
    (2606, "pg_constraint"),
    (2610, "pg_index"),
    (2611, "pg_inherits"),
    (2615, "pg_namespace"),
    (3256, "pg_policy"),
    (3381, "pg_statistic_ext"),
    (3456, "pg_collation"),
    (6104, "pg_publication"),
    (6106, "pg_publication_rel"),
    (6237, "pg_publication_namespace"),
];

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
    use LType::{Bool as B, Int4 as I, Oid as O, Text as T};
    Some(match table {
        "information_schema.key_column_usage" => &[
            ("constraint_name", T),
            ("table_schema", T),
            ("table_name", T),
            ("column_name", T),
            ("ordinal_position", I),
            ("constraint_schema", T),
        ],
        "pg_roles" => &[("oid", O), ("rolname", T)],
        "pg_class" => &[
            ("oid", O),
            ("relnamespace", O),
            ("relname", T),
            ("relkind", T),
            ("relchecks", I),
            ("relhasindex", B),
            ("relhasrules", B),
            ("relhastriggers", B),
            ("relrowsecurity", B),
            ("relforcerowsecurity", B),
            ("relispartition", B),
            ("reltablespace", O),
            ("reloftype", O),
            ("relpersistence", T),
            ("relreplident", T),
            ("relam", O),
            ("reltoastrelid", O),
            ("relpartbound", T),
            ("relowner", O),
        ],
        "pg_views" => &[("schemaname", T), ("viewname", T), ("viewowner", T), ("definition", T)],
        "pg_namespace" => &[("oid", O), ("nspname", T)],
        "pg_attribute" => &[
            ("attrelid", O),
            ("attname", T),
            ("atttypid", O),
            ("atttypmod", I),
            ("attnum", I),
            ("atthasdef", B),
            ("attnotnull", B),
            ("attcollation", O),
            ("attidentity", T),
            ("attgenerated", T),
            ("attisdropped", B),
        ],
        "pg_attrdef" => &[("adrelid", O), ("adnum", I), ("adbin", T)],
        "pg_type" => &[("oid", O), ("typname", T), ("typcollation", O), ("typnamespace", O)],
        "pg_collation" => &[("oid", O), ("collname", T)],
        "pg_am" => &[("oid", O), ("amname", T)],
        "pg_index" => &[
            ("indexrelid", O),
            ("indrelid", O),
            ("indisprimary", B),
            ("indisunique", B),
            ("indisclustered", B),
            ("indisvalid", B),
            ("indisreplident", B),
        ],
        "pg_constraint" => &[
            ("oid", O),
            ("conrelid", O),
            ("conindid", O),
            ("contype", T),
            ("conname", T),
            ("condeferrable", B),
            ("condeferred", B),
            ("conparentid", O),
            ("confrelid", O),
            ("conperiod", B),
        ],
        "pg_indexes" => &[
            ("schemaname", T),
            ("tablename", T),
            ("indexname", T),
            ("tablespace", T),
            ("indexdef", T),
        ],
        "pg_inherits" => {
            &[("inhrelid", O), ("inhparent", O), ("inhseqno", I), ("inhdetachpending", B)]
        }
        "pg_policy" => &[
            ("polname", T),
            ("polpermissive", B),
            ("polroles", T),
            ("polqual", T),
            ("polwithcheck", T),
            ("polcmd", T),
            ("polrelid", O),
        ],
        "pg_statistic_ext" => &[
            ("oid", O),
            ("stxrelid", O),
            ("stxnamespace", O),
            ("stxname", T),
            ("stxkind", T),
            ("stxstattarget", I),
        ],
        "pg_publication" => &[("oid", O), ("pubname", T), ("puballtables", B)],
        "pg_publication_namespace" => &[("pnpubid", O), ("pnnspid", O)],
        "pg_publication_rel" => {
            &[("prpubid", O), ("prrelid", O), ("prqual", T), ("prattrs", T), ("prexcept", B)]
        }
        _ => return None,
    })
}

#[derive(Default)]
pub(crate) struct Snapshot {
    objects: Option<Objects>,
}

impl Snapshot {
    pub(crate) fn scan(&mut self, plan: &mut Plan<'_>, table: &str) -> Result<Rows, RowError> {
        let text = |s: &str| Str(s.to_owned());
        match table {
            "pg_namespace" => {
                Ok(vec![vec![Int(CATALOG), text("pg_catalog")], vec![Int(PUBLIC), text("public")]])
            }
            "pg_collation" => Ok(vec![vec![Int(100), text("default")]]),
            "pg_am" => Ok(vec![
                vec![Int(2), text("heap")],
                vec![Int(403), text("btree")],
                vec![Int(405), text("hash")],
            ]),
            "pg_type" => Ok(types::all()),
            // No supported DDL creates these objects.
            "pg_roles"
            | "pg_inherits"
            | "pg_policy"
            | "pg_statistic_ext"
            | "pg_publication"
            | "pg_publication_namespace"
            | "pg_publication_rel" => Ok(Vec::new()),
            _ => {
                let objects = match &self.objects {
                    Some(objects) => objects,
                    None => self.objects.insert(Objects::load(plan)?),
                };
                objects.rows(table)
            }
        }
    }
}
