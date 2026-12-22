//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Read-only single-source views. A descriptor stores canonical SQL under
//! `sql/v/<name>`. The requesting transaction supplies both catalog and data.
//! Each view has at most one direct dependency. Resolve that chain on the
//! active snapshot before binding the current projection.

mod deparse;

use std::collections::BTreeSet;
use std::sync::Arc;

use basisdb_mvcc::Value;
use sqlparser::ast::{
    CreateTableOptions, CreateView, ObjectType, Query, SetExpr, Statement, TableFactor,
};

use crate::bind::ddl::check_table_name;
use crate::catalog::{ColumnDesc, TableSchema};
use crate::error::unsupported;
use crate::logical::{LType, Logical};
use crate::rows::RowError;
use crate::serve::{CatalogError, ServeError};
use crate::session::{Output, Tag};
use crate::settings::Settings;
use crate::write::Plan;
use crate::{Error, SqlError, bind, index};

const VIEWS: &[u8] = b"sql/v/";

pub(crate) fn key(name: &str) -> Vec<u8> {
    [VIEWS, name.as_bytes()].concat()
}

pub(crate) fn exists(plan: &mut Plan<'_>, name: &str) -> Result<bool, RowError> {
    Ok(plan.get(key(name))?.is_some())
}

/// DDL reads the same namespace as CREATE TABLE and CREATE INDEX. The
/// descriptor lookups participate in the batch's optimistic validation.
pub(crate) fn ddl(
    plan: &mut Plan<'_>,
    statement: &Statement,
    documents: &Result<BTreeSet<String>, CatalogError>,
) -> Result<Option<Output>, ServeError> {
    let tag = match statement {
        Statement::CreateView(view) => {
            let names = documents.as_ref().map_err(|e| CatalogError::Unavailable(e.to_string()))?;
            create(plan, view, names)?;
            Tag::CreateView
        }
        Statement::Drop {
            object_type: ObjectType::View,
            names,
            if_exists,
            cascade: false,
            restrict: _,
            purge: false,
            temporary: false,
            table: None,
        } => {
            let [name] = names.as_slice() else {
                return Err(Error::from(unsupported("dropping multiple views")).into());
            };
            let name = bind::relation_name(name).map_err(Error::from)?;
            if let Some(record) = plan.get(key(&name))? {
                check_drop(plan, &name, "view")?;
                plan.delete(&record);
            } else if plan.describe(&name)?.is_some() || index::exists(plan, &name)? {
                return Err(RowError::WrongObject { name, kind: "view" }.into());
            } else if !if_exists {
                return Err(RowError::UndefinedTable(name).into());
            }
            Tag::DropView
        }
        _ => return Ok(None),
    };
    Ok(Some(Output::Done { tag }))
}

fn create(
    plan: &mut Plan<'_>,
    view: &CreateView,
    documents: &BTreeSet<String>,
) -> Result<(), RowError> {
    let CreateView {
        name,
        query,
        or_alter: false,
        or_replace: false,
        materialized: false,
        secure: false,
        name_before_not_exists: false,
        columns,
        options: CreateTableOptions::None,
        cluster_by,
        comment: None,
        with_no_schema_binding: false,
        if_not_exists: false,
        temporary: false,
        copy_grants: false,
        to: None,
        params: None,
    } = view
    else {
        return Err(unsupported("these CREATE VIEW options").into());
    };
    if !columns.is_empty() || !cluster_by.is_empty() {
        return Err(unsupported("view column or clustering clauses").into());
    }
    let name = check_table_name(name)?;
    if documents.contains(&name)
        || plan.describe(&name)?.is_some()
        || exists(plan, &name)?
        || index::exists(plan, &name)?
    {
        return Err(RowError::DuplicateTable(name));
    }
    let (logical, base) = projection(plan, query, BTreeSet::new(), false)?;
    let mut aliases = BTreeSet::new();
    for (column, _) in logical.columns() {
        if !aliases.insert(column) {
            return Err(SqlError::DuplicateColumn(column.clone()).into());
        }
    }
    // Freeze typed literals to an unambiguous representation, while retaining
    // operations that depend on the *reading* session, such as AT LOCAL.
    let sql = deparse::definition(query, &logical, base.as_ref(), &Settings::default())?;
    let dependency = base.map_or(Value::Null, |table| Value::Str(table.name));
    plan.put(key(&name), Value::List(vec![dependency, Value::Str(sql)]), None);
    Ok(())
}

struct Source {
    name: String,
    schema: TableSchema,
    columns: Vec<(String, LType)>,
}

/// A chain has only one path. Keep it bounded even when loading a corrupt
/// descriptor and reject cycles before expanding them into query plans.
fn projection(
    plan: &mut Plan<'_>,
    query: &Query,
    mut path: BTreeSet<String>,
    stored: bool,
) -> Result<(Logical, Option<Source>), RowError> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(unsupported("views over set expressions").into());
    };
    if query.with.is_some() {
        return Err(unsupported("views over common tables").into());
    }
    let base = match select.from.as_slice() {
        [] => None,
        [item] if item.joins.is_empty() => {
            let TableFactor::Table { name, args: None, .. } = &item.relation else {
                return Err(unsupported("this view source").into());
            };
            // A stored dependency was resolved at CREATE VIEW time.
            let name =
                if stored { bind::relation_parts(name)?.0 } else { bind::relation_name(name)? };
            let schema = if let Some(desc) = plan.describe(&name)? {
                TableSchema::Rows(desc)
            } else {
                if !path.insert(name.clone()) {
                    return Err(RowError::Corrupt("cyclic view dependency".into()));
                }
                if path.len() > 16 {
                    return Err(RowError::Limit("view nesting"));
                }
                lookup_in(plan, &name, path)?
                    .ok_or_else(|| RowError::UndefinedTable(name.clone()))?
            };
            Some(Source { name, columns: schema.columns(), schema })
        }
        _ => return Err(unsupported("views over joins").into()),
    };
    let lookup = |name: &str| {
        let name = name.strip_prefix("public.").unwrap_or(name);
        base.as_ref().filter(|s| s.name == name).map(|s| s.schema.clone())
    };
    let logical = bind::query::bind(query, &lookup)?;
    Ok((logical, base))
}

fn parts(value: &Value) -> Result<(&Value, &str), RowError> {
    if let Value::List(fields) = value
        && let [source, Value::Str(sql)] = fields.as_slice()
        && matches!(source, Value::Null | Value::Str(_))
    {
        return Ok((source, sql));
    }
    Err(RowError::Corrupt("invalid view descriptor".into()))
}

fn decode(
    plan: &mut Plan<'_>,
    value: &Value,
    settings: &Settings,
    path: BTreeSet<String>,
) -> Result<(Logical, String), RowError> {
    let (source, sql) = parts(value)?;
    let mut statements = crate::parse(sql)?.into_iter();
    let (Some(Statement::Query(query)), None) = (statements.next(), statements.next()) else {
        return Err(RowError::Corrupt("invalid stored view query".into()));
    };
    let (logical, base) = projection(plan, &query, path, true)?;
    match (source, &base) {
        (Value::Str(expected), Some(table)) if table.name == *expected => {}
        (Value::Null, None) => {}
        _ => return Err(RowError::Corrupt("invalid view dependency".into())),
    }
    // The storage boundary accepts exactly the language CREATE VIEW can
    // write. In particular an injected subquery cannot bypass that grammar.
    let definition = deparse::definition(&query, &logical, base.as_ref(), settings)?;
    Ok((logical, definition))
}

pub(crate) fn lookup(plan: &mut Plan<'_>, name: &str) -> Result<Option<TableSchema>, RowError> {
    let schema = lookup_in(plan, name, BTreeSet::new())?;
    if schema.is_some() && crate::settings::current().restrictions.views {
        return Err(RowError::Unsupported("a view under restrict_nonsystem_relation_kind".into()));
    }
    Ok(schema)
}

fn lookup_in(
    plan: &mut Plan<'_>,
    name: &str,
    path: BTreeSet<String>,
) -> Result<Option<TableSchema>, RowError> {
    let Some(record) = plan.get(key(name))? else { return Ok(None) };
    let (logical, _) = decode(plan, &record.record.value, &Settings::default(), path)?;
    Ok(Some(TableSchema::Common(Arc::new(logical))))
}

/// The prefix read prevents a concurrent CREATE VIEW from racing a drop.
pub(crate) fn check_drop(
    plan: &mut Plan<'_>,
    name: &str,
    kind: &'static str,
) -> Result<(), RowError> {
    for view in plan.scan(basisdb_mvcc::txn::prefix_range(VIEWS.to_vec()))? {
        let (source, _) = parts(&view.record.value)?;
        if matches!(source,Value::Str(base) if base == name) {
            return Err(RowError::DependentViews { name: name.to_owned(), kind });
        }
    }
    Ok(())
}

pub(crate) struct View {
    pub base: Option<String>,
    pub name: String,
    pub columns: Vec<ColumnDesc>,
    pub definition: String,
}

pub(crate) fn catalog(plan: &mut Plan<'_>) -> Result<Vec<View>, RowError> {
    let settings = crate::settings::current();
    let mut rows = Vec::new();
    for record in plan.scan(basisdb_mvcc::txn::prefix_range(VIEWS.to_vec()))? {
        let name = std::str::from_utf8(&record.key[VIEWS.len()..])
            .map_err(|_| RowError::Corrupt("invalid view name".into()))?;
        let (logical, definition) = decode(plan, &record.record.value, &settings, BTreeSet::new())?;
        let columns = logical
            .columns()
            .iter()
            .map(|(name, expr)| ColumnDesc {
                name: name.clone(),
                ty: expr.ty(),
                default: None,
                not_null: false,
                max_chars: None,
            })
            .collect();
        let base = match parts(&record.record.value)?.0 {
            Value::Str(name) => Some(name.clone()),
            Value::Null => None,
            _ => return Err(RowError::Corrupt("invalid view dependency".into())),
        };
        rows.push(View { name: name.into(), base, columns, definition });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests;
