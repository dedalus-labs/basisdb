//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Cluster-level metadata. The SQL endpoint currently supports one owner
//! and one logical database. Both names come from the startup parameters.

use super::{
    Bool, CATALOG, Int, Null, OWNER, PUBLIC, RowError, Rows, Str, Value, objects::object_id,
};
use crate::{routine, settings, write::Plan};

pub(super) fn rows(table: &str, plan: &mut Plan<'_>) -> Result<Option<Rows>, RowError> {
    let text = |name: &str| Str(name.to_owned());
    Ok(Some(match table {
        "pg_settings" => settings::entries()
            .into_iter()
            .map(|(key, value)| vec![text(key), Str(value)])
            .collect(),
        "pg_roles" => vec![vec![Int(OWNER), Str(settings::current().role)]],
        // The SQL service uses UTF-8 (PostgreSQL encoding 6) and bytewise
        // collation. No heap transaction ID or multixact needs freezing.
        "pg_database" => vec![vec![
            Int(5),
            Str(settings::current().database),
            Int(OWNER),
            Int(6),
            text("C"),
            text("C"),
            Int(0),
            Null,
            Bool(false),
            Int(-1),
            Int(0),
            text("c"),
            Null,
            Null,
            Null,
            Int(1663),
        ]],
        "pg_namespace" => vec![
            vec![Int(CATALOG), text("pg_catalog"), Int(OWNER), Null],
            vec![Int(PUBLIC), text("public"), Int(OWNER), Null],
        ],
        "pg_tablespace" => vec![vec![Int(1663), text("pg_default"), Int(OWNER), Null, Null]],
        "pg_collation" => vec![vec![Int(100), text("default"), Int(CATALOG), Int(OWNER), Int(-1)]],
        "pg_am" => vec![
            vec![Int(2), text("heap"), text("t"), Int(3)],
            vec![Int(403), text("btree"), text("i"), Int(330)],
            vec![Int(405), text("hash"), text("i"), Int(331)],
        ],
        // PL/pgSQL is interpreted by BasisDB, with no C handler OIDs.
        "pg_language" => vec![vec![
            Int(language()),
            text("plpgsql"),
            Bool(true),
            Int(0),
            Int(0),
            Int(0),
            Null,
            Int(OWNER),
            Bool(true),
        ]],
        "pg_proc" => procedures(plan)?,
        _ => return Ok(None),
    }))
}

fn language() -> i64 {
    object_id("plpgsql")
}

fn procedures(plan: &mut Plan<'_>) -> Result<Rows, RowError> {
    let mut rows = vec![];
    let mut ids = std::collections::BTreeSet::new();
    for definition in routine::catalog(plan)? {
        let id = object_id(&definition.name);
        if !ids.insert(id) {
            return Err(RowError::Unsupported(format!(
                "conflicting function OID for {}",
                definition.name
            )));
        }
        let arity = definition.arguments.len();
        let count =
            i16::try_from(arity).map_err(|_| RowError::Overflow("function arity".into()))?;
        // The stored routine grammar accepts only named text arguments and
        // scalar text returns. PostgreSQL represents proargtypes as oidvector.
        let text = pgwire::api::Type::TEXT.oid();
        let parameter_types = vec![text.to_string(); arity].join(" ");
        rows.push(vec![
            Int(id),
            Str(definition.name),
            Int(language()),
            Int(count.into()),
            Str(parameter_types),
            Int(text.into()),
            Null,
            Int(PUBLIC),
            Int(OWNER),
            Str("f".into()),
            Str(definition.source),
            Value::List(definition.arguments.into_iter().map(Str).collect()),
            Bool(false),
        ]);
    }
    Ok(rows)
}
