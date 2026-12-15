//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds a query using one lexical scope per SELECT.

mod constant;

use sqlparser::ast::{
    Distinct, Expr, GroupByExpr, Ident, LimitClause, OrderBy, OrderByExpr, OrderByKind,
    OrderByOptions, OrderBySort, Query, Select, SelectFlavor, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, Value, WildcardAdditionalOptions,
};

use super::expr::{Exprs, boolean};
use super::scope::{self, Scope};
use super::sets;
use super::{Lookup, column_name, ident_name, object_name, reject};
use crate::error::{SqlError, unsupported};
use crate::logical::{LAgg, LExpr, LType, Logical, SortKey};
pub(super) fn check_query(query: &Query) -> Result<(), SqlError> {
    let Query {
        with: _,
        body: _,
        order_by: _,
        limit_clause: _,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    reject(&[
        (fetch.is_some(), "FETCH"),
        (!locks.is_empty(), "row locking clauses"),
        (for_clause.is_some(), "FOR clauses"),
        (settings.is_some(), "SETTINGS"),
        (format_clause.is_some(), "FORMAT"),
        (!pipe_operators.is_empty(), "pipe operators"),
    ])
}

pub(crate) fn bind(query: &Query, lookup: Lookup<'_>) -> Result<Logical, SqlError> {
    bind_in(query, lookup, None)
}

pub(super) fn bind_in<'a>(
    query: &Query,
    lookup: Lookup<'a>,
    outer: Option<&'a Scope<'a>>,
) -> Result<Logical, SqlError> {
    check_query(query)?;
    let mut plan = if let Some(with) = &query.with {
        let bindings = super::common::bind(with, lookup)?;
        let visible = |name: &str| match bindings.get(name) {
            Some(plan) => Some(crate::catalog::TableSchema::Common(plan.clone())),
            None => lookup(name),
        };
        bind_body(&query.body, query.order_by.as_ref(), &visible, outer)?
    } else {
        bind_body(&query.body, query.order_by.as_ref(), lookup, outer)?
    };
    let (limit, offset) = limit(query.limit_clause.as_ref())?;
    if limit.is_some() || offset > 0 {
        plan = Logical::Limit { input: Box::new(plan), limit, offset };
    }
    Ok(plan)
}

fn bind_body<'a>(
    body: &SetExpr,
    order_by: Option<&OrderBy>,
    lookup: Lookup<'a>,
    outer: Option<&'a Scope<'a>>,
) -> Result<Logical, SqlError> {
    let plan = match body {
        SetExpr::Table(table) => table_body(table, lookup)?,
        SetExpr::Select(select) => return bind_select(select, order_by, lookup, outer),
        SetExpr::Query(query) => bind_in(query, lookup, outer)?,
        SetExpr::Values(values) => {
            sets::values(values, &Scope { lookup: Some(lookup), outer, ..Scope::default() })?
        }
        SetExpr::SetOperation { left, right, op, set_quantifier } => sets::combine(
            bind_body(left, None, lookup, outer)?,
            bind_body(right, None, lookup, outer)?,
            *op,
            *set_quantifier,
        )?,
        _ => return Err(unsupported("this query body")),
    };
    let mut keys = Vec::new();
    for item in order_items(order_by)? {
        let columns = plan.columns();
        let column = match item.expr {
            Expr::Identifier(id) => {
                position(id, columns)?.ok_or_else(|| SqlError::UnknownColumn(ident_name(id)))?
            }
            Expr::Value(_) => ordinal(item.expr, columns.len())?,
            _ => return Err(unsupported("set ordering by an expression")),
        };
        keys.push(SortKey { column, desc: item.desc, nulls_first: item.nulls_first });
    }
    Ok(if keys.is_empty() { plan } else { Logical::Sort { input: Box::new(plan), keys } })
}

/// TABLE in a derived query exposes each column in its declared order.
fn table_body(source: &sqlparser::ast::Table, lookup: Lookup<'_>) -> Result<Logical, SqlError> {
    let (Some(id), None) = (&source.table_name, &source.schema_name) else {
        return Err(unsupported("qualified TABLE query"));
    };
    let (table, schema) = super::table(&id.clone().into(), lookup)?;
    if let crate::catalog::TableSchema::Common(binding) = schema {
        return Ok((*binding).clone());
    }
    let fields = schema.columns();
    let input = Box::new(Logical::Scan { table, alias: None, width: fields.len() });
    let exprs = fields
        .into_iter()
        .enumerate()
        .map(|(index, (name, ty))| (name, LExpr::Column { index, ty }))
        .collect();
    Ok(Logical::Project { input, exprs })
}

fn bind_select<'a>(
    select: &Select,
    order_by: Option<&OrderBy>,
    lookup: Lookup<'a>,
    outer: Option<&'a Scope<'a>>,
) -> Result<Logical, SqlError> {
    check_select(select)?;
    let (plan, columns) = scope::bind(&select.from, lookup, outer)?;
    let selection = if let Some(expr) = &select.selection {
        let pred = Exprs::row(&columns, "WHERE").bind(expr)?;
        boolean("WHERE", &pred)?;
        Some(pred)
    } else {
        None
    };
    let source = constant::Source { plan, selection };
    let mut items = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        items.extend(select_items(item, &columns)?);
    }
    let group = group_keys(&select.group_by, &items, &columns)?;

    let mut aggs = Vec::new();
    let mut exprs = Vec::with_capacity(items.len());
    let mut windows = Vec::new();
    for (name, item) in &items {
        exprs
            .push((name.clone(), Exprs::projection(&columns, &mut aggs, &mut windows).bind(item)?));
    }
    let having = match &select.having {
        Some(pred) => {
            let pred = Exprs::grouped(&columns, &mut aggs).bind(pred)?;
            boolean("HAVING", &pred)?;
            Some(pred)
        }
        None => None,
    };
    // Register hidden sort slots before regrouping so they pass the same
    // validation and aggregate remapping as the visible projection.
    let visible = exprs.len();
    let mut keys = Vec::new();
    for item in order_items(order_by)? {
        let target = sort_target(item.expr, &items, &columns, &mut aggs)?;
        keys.push(SortKey {
            column: target.column(&mut exprs),
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }

    let distinct = matches!(select.distinct, Some(Distinct::Distinct));
    let grouped = !group.is_empty() || !aggs.is_empty() || having.is_some();
    if !windows.is_empty() && (grouped || distinct) {
        return Err(unsupported("grouping or DISTINCT with window functions"));
    }
    let plan = if grouped {
        let regroup = |e: LExpr| regroup(e, &group, &columns);
        for (_, expr) in &mut exprs {
            *expr = regroup(expr.clone())?;
        }
        let having = having.map(regroup).transpose()?;
        constant::grouped(source, group, aggs, having, &mut exprs)
    } else {
        exprs = exprs.into_iter().map(|(name, expr)| (name, constant::project(expr))).collect();
        let plan = source.restrict(None);
        if windows.is_empty() { plan } else { Logical::Window { input: Box::new(plan), windows } }
    };
    finish(plan, exprs, keys, visible, distinct)
}

fn finish(
    mut plan: Logical,
    mut exprs: Vec<(String, LExpr)>,
    keys: Vec<SortKey>,
    visible: usize,
    distinct: bool,
) -> Result<Logical, SqlError> {
    // ORDER BY may name a column absent from the select list. Project
    // hidden expressions once, sort on them, then remove them from output.
    let projection = if exprs.len() == visible {
        None
    } else {
        if distinct {
            return Err(unsupported("DISTINCT with an unprojected sort key"));
        }
        Some(
            exprs[..visible]
                .iter()
                .enumerate()
                .map(|(index, (name, expr))| (name.clone(), LExpr::Column { index, ty: expr.ty() }))
                .collect(),
        )
    };
    // DISTINCT groups the final projection after HAVING. The replacement
    // slots keep the output names and never re-evaluate volatile inputs.
    if distinct {
        let group = exprs
            .iter_mut()
            .enumerate()
            .map(|(index, (_, expr))| {
                let slot = LExpr::Column { index, ty: expr.ty() };
                std::mem::replace(expr, slot)
            })
            .collect();
        plan = Logical::Aggregate { input: Box::new(plan), group, aggs: Vec::new() };
    }
    plan = Logical::Project { input: Box::new(plan), exprs };
    if !keys.is_empty() {
        plan = Logical::Sort { input: Box::new(plan), keys };
    }
    if let Some(exprs) = projection {
        plan = Logical::Project { input: Box::new(plan), exprs };
    }
    Ok(plan)
}

fn check_select(select: &Select) -> Result<(), SqlError> {
    let Select {
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers,
        top,
        top_before_distinct: _,
        projection: _,
        exclude,
        into,
        from: _,
        lateral_views,
        prewhere,
        selection: _,
        connect_by,
        group_by: _,
        cluster_by,
        distribute_by,
        sort_by,
        having: _,
        named_window,
        qualify,
        window_before_qualify: _,
        value_table_mode,
        flavor,
    } = select;
    reject(&[
        (!optimizer_hints.is_empty(), "optimizer hints"),
        (matches!(distinct, Some(Distinct::On(_))), "SELECT DISTINCT ON"),
        (select_modifiers.is_some(), "SELECT modifiers"),
        (top.is_some(), "TOP"),
        (exclude.is_some(), "EXCLUDE"),
        (into.is_some(), "SELECT INTO"),
        (!lateral_views.is_empty(), "LATERAL VIEW"),
        (prewhere.is_some(), "PREWHERE"),
        (!connect_by.is_empty(), "CONNECT BY"),
        (!cluster_by.is_empty(), "CLUSTER BY"),
        (!distribute_by.is_empty(), "DISTRIBUTE BY"),
        (!sort_by.is_empty(), "SORT BY"),
        (!named_window.is_empty(), "WINDOW"),
        (qualify.is_some(), "QUALIFY"),
        (value_table_mode.is_some(), "SELECT AS VALUE"),
        (*flavor != SelectFlavor::Standard, "FROM-first SELECT"),
    ])
}

/// The named expressions one select item stands for. `*` stands for every
/// column of the table, in catalog order.
fn select_items(item: &SelectItem, columns: &Scope<'_>) -> Result<Vec<(String, Expr)>, SqlError> {
    match item {
        SelectItem::UnnamedExpr(expr) => Ok(vec![(column_name(expr), expr.clone())]),
        SelectItem::ExprWithAlias { expr, alias } => Ok(vec![(ident_name(alias), expr.clone())]),
        SelectItem::QualifiedWildcard(
            SelectItemQualifiedWildcardKind::ObjectName(name),
            options,
        ) => {
            check_wildcard(options)?;
            columns.expand(Some(&object_name(name)?))
        }
        SelectItem::Wildcard(options) => {
            check_wildcard(options)?;
            columns.expand(None)
        }
        SelectItem::QualifiedWildcard(..) => Err(unsupported("expression wildcards")),
        SelectItem::ExprWithAliases { .. } => Err(unsupported("multiple aliases")),
    }
}

fn check_wildcard(options: &WildcardAdditionalOptions) -> Result<(), SqlError> {
    let WildcardAdditionalOptions {
        wildcard_token: _,
        opt_ilike,
        opt_exclude,
        opt_except,
        opt_replace,
        opt_rename,
        opt_alias,
    } = options;
    reject(&[
        (opt_ilike.is_some(), "SELECT * ILIKE"),
        (opt_exclude.is_some(), "SELECT * EXCLUDE"),
        (opt_except.is_some(), "SELECT * EXCEPT"),
        (opt_replace.is_some(), "SELECT * REPLACE"),
        (opt_rename.is_some(), "SELECT * RENAME"),
        (opt_alias.is_some(), "an alias on SELECT *"),
    ])
}

/// Postgres resolves a bare GROUP BY name to an input column first, then to an
/// output alias.
fn group_keys(
    group_by: &GroupByExpr,
    items: &[(String, Expr)],
    columns: &Scope<'_>,
) -> Result<Vec<LExpr>, SqlError> {
    let GroupByExpr::Expressions(keys, modifiers) = group_by else {
        return Err(unsupported("GROUP BY ALL"));
    };
    if !modifiers.is_empty() {
        return Err(unsupported("GROUP BY modifiers"));
    }
    let mut row = Exprs::row(columns, "GROUP BY");
    keys.iter()
        .map(|key| match key {
            Expr::Value(_) => row.bind(&items[ordinal(key, items.len())?].1),
            Expr::Identifier(id)
                if matches!(columns.resolve(None, id), Err(SqlError::UnknownColumn(_))) =>
            {
                match position(id, items)? {
                    Some(i) => row.bind(&items[i].1),
                    None => row.bind(key),
                }
            }
            _ => row.bind(key),
        })
        .collect()
}

pub(super) struct OrderItem<'a> {
    pub(super) expr: &'a Expr,
    pub(super) desc: bool,
    pub(super) nulls_first: bool,
}

/// Postgres sorts nulls as larger than every value unless told otherwise.
fn order_items(order_by: Option<&OrderBy>) -> Result<Vec<OrderItem<'_>>, SqlError> {
    let Some(OrderBy { kind, interpolate }) = order_by else {
        return Ok(Vec::new());
    };
    let OrderByKind::Expressions(items) = kind else {
        return Err(unsupported("ORDER BY ALL"));
    };
    reject(&[(interpolate.is_some(), "INTERPOLATE")])?;
    order_terms(items)
}

pub(super) fn order_terms(items: &[OrderByExpr]) -> Result<Vec<OrderItem<'_>>, SqlError> {
    items
        .iter()
        .map(|OrderByExpr { expr, options: OrderByOptions { sort, nulls_first }, with_fill }| {
            reject(&[(with_fill.is_some(), "WITH FILL")])?;
            let desc = match sort {
                None | Some(OrderBySort::Asc) => false,
                Some(OrderBySort::Desc) => true,
                Some(_) => return Err(unsupported("ORDER BY USING")),
            };
            Ok(OrderItem { expr, desc, nulls_first: nulls_first.unwrap_or(desc) })
        })
        .collect()
}

enum SortTarget {
    Alias(usize),
    Expr(LExpr),
}

impl SortTarget {
    fn column(self, exprs: &mut Vec<(String, LExpr)>) -> usize {
        match self {
            Self::Alias(column) => column,
            Self::Expr(expr) => exprs.iter().position(|(_, e)| *e == expr).unwrap_or_else(|| {
                let index = exprs.len();
                exprs.push((String::new(), expr));
                index
            }),
        }
    }
}

/// Postgres resolves a bare ORDER BY name to an output alias first.
fn sort_target(
    expr: &Expr,
    items: &[(String, Expr)],
    columns: &Scope<'_>,
    aggs: &mut Vec<LAgg>,
) -> Result<SortTarget, SqlError> {
    match expr {
        // The row engine compares UTF-8 bytes, which is the C collation.
        Expr::Collate { expr, collation } if object_name(collation)? == "C" => {
            let bound = Exprs::grouped(columns, aggs).bind(expr)?;
            if bound.ty() != LType::Text {
                return Err(unsupported("C collation on a non-text column"));
            }
            Ok(SortTarget::Expr(bound))
        }
        Expr::Value(_) => Ok(SortTarget::Alias(ordinal(expr, items.len())?)),
        Expr::Identifier(id) => match position(id, items)? {
            Some(column) => Ok(SortTarget::Alias(column)),
            None => Exprs::grouped(columns, aggs).bind(expr).map(SortTarget::Expr),
        },
        _ => Exprs::grouped(columns, aggs).bind(expr).map(SortTarget::Expr),
    }
}

fn ordinal(expr: &Expr, n: usize) -> Result<usize, SqlError> {
    let i = number(expr, "position")?;
    usize::try_from(i)
        .ok()
        .filter(|p| (1..=n).contains(p))
        .map(|i| i - 1)
        .ok_or_else(|| SqlError::Syntax("Position outside the select list".into()))
}

fn position<T: PartialEq>(id: &Ident, items: &[(String, T)]) -> Result<Option<usize>, SqlError> {
    let name = ident_name(id);
    let mut found = items.iter().enumerate().filter(|(_, (n, _))| *n == name);
    let Some((i, (_, first))) = found.next() else { return Ok(None) };
    if found.any(|(_, (_, item))| first != item) {
        return Err(SqlError::Ambiguous(name));
    }
    Ok(Some(i))
}

fn regroup(expr: LExpr, group: &[LExpr], columns: &Scope<'_>) -> Result<LExpr, SqlError> {
    if let Some(index) = group.iter().position(|g| *g == expr) {
        return Ok(LExpr::Column { index, ty: expr.ty() });
    }
    match expr {
        LExpr::Column { index, ty } if index >= columns.fields.len() => {
            Ok(LExpr::Column { index: group.len() + index - columns.fields.len(), ty })
        }
        LExpr::Column { index, .. } => {
            let field = &columns.fields[index];
            Err(SqlError::Ungrouped(format!("{}.{}", field.relation, field.name)))
        }
        LExpr::Scalar { .. } | LExpr::Exists(_) | LExpr::Member { .. } => {
            Err(unsupported("subquery over grouped slots"))
        }
        other => other.try_map_children(|child| regroup(child, group, columns)),
    }
}

fn number(expr: &Expr, clause: &str) -> Result<u64, SqlError> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::Number(n, false) => n.parse().map_err(|_| unsupported(format!("{clause} {n}"))),
            _ => Err(unsupported(format!("{clause} other than a number"))),
        },
        _ => Err(unsupported(format!("{clause} other than a number"))),
    }
}

fn limit(clause: Option<&LimitClause>) -> Result<(Option<u64>, u64), SqlError> {
    match clause {
        None => Ok((None, 0)),
        Some(LimitClause::LimitOffset { limit, offset, limit_by }) if limit_by.is_empty() => {
            let limit = limit.as_ref().map(|e| number(e, "LIMIT")).transpose()?;
            let offset = match offset {
                None => 0,
                Some(offset) => number(&offset.value, "OFFSET")?,
            };
            Ok((limit, offset))
        }
        Some(_) => Err(unsupported("LIMIT BY and MySQL LIMIT offsets")),
    }
}
