//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bind WITH entries from left to right. The definition sees only prior
//! entries. References carry the same shared plan into the row executor.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Lookup, ident_name, query, scope};
use crate::catalog::TableSchema;
use crate::error::{SqlError, unsupported};
use crate::logical::{LExpr, Logical};
use sqlparser::ast::{CteAsMaterialized, With};

pub(super) fn bind(
    with: &With,
    lookup: Lookup<'_>,
) -> Result<BTreeMap<String, Arc<Logical>>, SqlError> {
    if with.recursive {
        return Err(unsupported("recursive common tables"));
    }
    let mut bindings: BTreeMap<String, Arc<Logical>> = BTreeMap::new();
    for entry in &with.cte_tables {
        if entry.from.is_some() || entry.materialized == Some(CteAsMaterialized::NotMaterialized) {
            return Err(unsupported("this common table option"));
        }
        let name = ident_name(&entry.alias.name);
        if bindings.contains_key(&name) {
            return Err(SqlError::DuplicateRelation(name));
        }
        let visible = |table: &str| match bindings.get(table) {
            Some(plan) => Some(TableSchema::Common(plan.clone())),
            None => lookup(table),
        };
        let input = query::bind(&entry.query, &visible)?;
        let mut fields =
            scope::Scope::table(&name, input.columns().iter().map(|(n, e)| (n.clone(), e.ty())))
                .fields;
        scope::rename(&entry.alias, &mut fields)?;
        let exprs = fields
            .into_iter()
            .enumerate()
            .map(|(index, f)| (f.name, LExpr::Column { index, ty: f.ty }))
            .collect();
        let projection = Logical::Project { input: Box::new(input), exprs };
        bindings.insert(name, Arc::new(projection));
    }
    Ok(bindings)
}
