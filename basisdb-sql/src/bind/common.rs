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
use sqlparser::ast::{
    Cte, CteAsMaterialized, Query, SetExpr, SetOperator, SetQuantifier, With, visit_relations,
};
use std::ops::ControlFlow;

pub(super) fn bind(
    with: &With,
    lookup: Lookup<'_>,
) -> Result<BTreeMap<String, Arc<Logical>>, SqlError> {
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
        let plan = if with.recursive && references(&entry.query, &name) > 0 {
            recursive(entry, &name, &visible)?
        } else {
            project(query::bind(&entry.query, &visible)?, entry, &name)?
        };
        bindings.insert(name, Arc::new(plan));
    }
    Ok(bindings)
}

fn project(input: Logical, entry: &Cte, name: &str) -> Result<Logical, SqlError> {
    let mut fields =
        scope::Scope::table(name, input.columns().iter().map(|(n, e)| (n.clone(), e.ty()))).fields;
    scope::rename(&entry.alias, &mut fields)?;
    let exprs = fields
        .into_iter()
        .enumerate()
        .map(|(index, f)| (f.name, LExpr::Column { index, ty: f.ty }))
        .collect();
    Ok(Logical::Project { input: Box::new(input), exprs })
}

fn references(query: &Query, name: &str) -> usize {
    let mut count = 0;
    let _: ControlFlow<()> = visit_relations(query, |relation| {
        if super::object_name(relation).as_deref() == Ok(name) {
            count += 1;
        }
        ControlFlow::Continue(())
    });
    count
}

/// Bind the anchor first, then bind the recursive term against exactly its
/// named output slots. A type change would invalidate the next iteration.
fn recursive(entry: &Cte, name: &str, lookup: Lookup<'_>) -> Result<Logical, SqlError> {
    let query = &entry.query;
    query::check_query(query)?;
    let SetExpr::SetOperation { left, right, op: SetOperator::Union, set_quantifier } =
        query.body.as_ref()
    else {
        return Err(unsupported("recursive query without UNION"));
    };
    if query.order_by.is_some() || query.limit_clause.is_some() || query.with.is_some() {
        return Err(unsupported("recursive query modifiers"));
    }
    let all = match set_quantifier {
        SetQuantifier::All => true,
        SetQuantifier::None | SetQuantifier::Distinct => false,
        _ => return Err(unsupported("recursive union by name")),
    };
    let arm = |part: &SetExpr| Query { body: Box::new(part.clone()), ..query.as_ref().clone() };
    let first = arm(left);
    let next = arm(right);
    if references(&first, name) != 0 || references(&next, name) != 1 {
        return Err(unsupported("nonlinear recursion"));
    }
    let seed = Arc::new(project(query::bind(&first, lookup)?, entry, name)?);
    let visible = |table: &str| {
        if table == name { Some(TableSchema::Common(seed.clone())) } else { lookup(table) }
    };
    let step = query::bind(&next, &visible)?;
    if !seed.columns().iter().map(|c| c.1.ty()).eq(step.columns().iter().map(|c| c.1.ty())) {
        return Err(unsupported("recursive term has different column types"));
    }
    Ok(Logical::Recursive { seed, step: Box::new(step), all })
}
