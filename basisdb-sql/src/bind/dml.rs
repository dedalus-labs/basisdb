//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds `INSERT`, `UPDATE` and `DELETE` on a row table.

use sqlparser::ast::{
    Assignment, AssignmentTarget, ConflictTarget, Delete, Expr, FromTable, Insert, ObjectName,
    OnConflict, OnConflictAction, OnInsert, Query, SelectItem, SetExpr, TableFactor, TableObject,
    TableWithJoins, Update, Values,
};

use super::expr::{Exprs, boolean};
use super::scope::Scope;
use super::{Lookup, object_name, reject, row_table};
use crate::catalog::TableDesc;
use crate::error::{SqlError, unsupported};
use crate::logical::{Command, InsertSource, LExpr, LType, Literal};

fn check_insert(insert: &Insert) -> Result<(), SqlError> {
    let Insert {
        insert_token: _,
        optimizer_hints,
        or,
        ignore,
        into: _,
        table: _,
        table_alias,
        columns: _,
        by_name,
        overwrite,
        source: _,
        assignments,
        partitioned,
        after_columns,
        overriding,
        has_table_keyword,
        on: _,
        returning: _,
        output,
        replace_into,
        priority,
        insert_alias,
        settings,
        format_clause,
        multi_table_insert_type,
        multi_table_into_clauses,
        multi_table_when_clauses,
        multi_table_else_clause,
    } = insert;
    if or.is_some() {
        return Err(SqlError::Syntax("expected INTO after INSERT".into()));
    }
    reject(&[
        (!optimizer_hints.is_empty(), "optimizer hints"),
        (*ignore, "INSERT IGNORE"),
        (table_alias.is_some(), "an alias on the INSERT target"),
        (*by_name, "INSERT BY NAME"),
        (*overwrite, "INSERT OVERWRITE"),
        (!assignments.is_empty(), "INSERT SET"),
        (partitioned.is_some(), "PARTITION"),
        (!after_columns.is_empty(), "PARTITION"),
        (overriding.is_some(), "OVERRIDING"),
        (*has_table_keyword, "INSERT INTO TABLE"),
        (output.is_some(), "OUTPUT"),
        (*replace_into, "REPLACE INTO"),
        (priority.is_some(), "INSERT priorities"),
        (insert_alias.is_some(), "INSERT aliases"),
        (settings.is_some(), "SETTINGS"),
        (format_clause.is_some(), "FORMAT"),
        (multi_table_insert_type.is_some(), "multi-table INSERT"),
        (!multi_table_into_clauses.is_empty(), "multi-table INSERT"),
        (!multi_table_when_clauses.is_empty(), "multi-table INSERT"),
        (multi_table_else_clause.is_some(), "multi-table INSERT"),
    ])
}

pub(super) fn insert(insert: &Insert, lookup: Lookup<'_>) -> Result<Command, SqlError> {
    check_insert(insert)?;
    let TableObject::TableName(name) = &insert.table else {
        return Err(unsupported("INSERT into a table function"));
    };
    let desc = row_table(name, lookup)?;
    let targets = bind_targets(&desc, &insert.columns)?;
    let source = match insert.source.as_deref() {
        None => InsertSource::Values(vec![vec![None; desc.columns.len()]]),
        Some(source) => bind_source(source, &desc, &targets, lookup)?,
    };
    let returning = insert
        .returning
        .iter()
        .flatten()
        .map(|item| {
            let SelectItem::UnnamedExpr(Expr::Identifier(id)) = item else {
                return Err(unsupported("RETURNING expressions other than columns"));
            };
            find_column(&desc, &super::ident_name(id))
        })
        .collect::<Result<_, _>>()?;
    let on_conflict = insert.on.as_ref().map(|clause| conflict(&desc, clause)).transpose()?;
    Ok(Command::Insert { table: desc.name, source, returning, on_conflict })
}

/// Accept a single constant assignment on primary key conflict.
fn conflict(desc: &TableDesc, clause: &OnInsert) -> Result<(usize, LExpr), SqlError> {
    let OnInsert::OnConflict(OnConflict {
        conflict_target: Some(ConflictTarget::Columns { columns, predicate: None }),
        action: OnConflictAction::DoUpdate(update),
    }) = clause
    else {
        return Err(unsupported("this ON CONFLICT action"));
    };
    let target = columns
        .iter()
        .map(|id| find_column(desc, &super::ident_name(id)))
        .collect::<Result<Vec<_>, _>>()?;
    if target != desc.primary_key || update.selection.is_some() {
        return Err(unsupported("this ON CONFLICT target"));
    }
    let [Assignment { target: AssignmentTarget::ColumnName(name), value }] =
        update.assignments.as_slice()
    else {
        return Err(unsupported("this ON CONFLICT update"));
    };
    let index = find_column(desc, &object_name(name)?)?;
    if desc.primary_key.contains(&index) {
        return Err(unsupported("updating a primary key"));
    }
    let expr =
        Exprs::row(&Scope::default(), "ON CONFLICT").bind_as(value, desc.columns[index].ty)?;
    Ok((index, assignment(desc, index, expr)?))
}

/// The column index each value of a row lands in.
pub(crate) fn bind_targets(
    desc: &TableDesc,
    columns: &[ObjectName],
) -> Result<Vec<usize>, SqlError> {
    if columns.is_empty() {
        return Ok((0..desc.columns.len()).collect());
    }
    let mut targets = Vec::with_capacity(columns.len());
    for name in columns {
        let name = object_name(name)?;
        let index = find_column(desc, &name)?;
        if targets.contains(&index) {
            return Err(SqlError::DuplicateColumn(name));
        }
        targets.push(index);
    }
    Ok(targets)
}

fn bind_source(
    source: &Query,
    desc: &TableDesc,
    targets: &[usize],
    lookup: Lookup<'_>,
) -> Result<InsertSource, SqlError> {
    // Plain VALUES is context typed and permits DEFAULT in individual cells.
    if let SetExpr::Values(Values { explicit_row: false, value_keyword: false, rows }) =
        source.body.as_ref()
        && source.with.is_none()
        && source.order_by.is_none()
        && source.limit_clause.is_none()
    {
        super::query::check_query(source)?;
        return rows
            .iter()
            .map(|row| bind_row(desc, targets, row))
            .collect::<Result<Vec<_>, _>>()
            .map(InsertSource::Values);
    }

    let input = super::query::bind(source, lookup)?;
    check_width(targets.len(), input.columns().len())?;
    let mut assignments = vec![None; desc.columns.len()];
    for (index, (&slot, (_, expr))) in targets.iter().zip(input.columns()).enumerate() {
        // A bare string in a projection can acquire its destination type.
        // Other expressions have already been evaluated once by the query.
        let value = match expr {
            LExpr::Lit(Literal::Text(_)) => expr.clone(),
            _ => LExpr::Column { index, ty: expr.ty() },
        };
        assignments[slot] = Some(assignment(desc, slot, value)?);
    }
    Ok(InsertSource::Query { input: Box::new(input), assignments })
}

fn check_width(targets: usize, values: usize) -> Result<(), SqlError> {
    if targets != values {
        return Err(SqlError::Syntax(format!(
            "INSERT names {targets} columns but a row has {values} values."
        )));
    }
    Ok(())
}

/// A missing expression uses the column default. Explicit NULL stays NULL.
fn bind_row(
    desc: &TableDesc,
    targets: &[usize],
    row: &[Expr],
) -> Result<Vec<Option<LExpr>>, SqlError> {
    check_width(targets.len(), row.len())?;
    let mut full = vec![None; desc.columns.len()];
    for (&index, expr) in targets.iter().zip(row) {
        if matches!(expr, Expr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("default"))
        {
            continue;
        }
        let value =
            Exprs::row(&Scope::default(), "VALUES").bind_as(expr, desc.columns[index].ty)?;
        full[index] = Some(assignment(desc, index, value).map_err(|e| match (expr, &e) {
            (
                Expr::Value(v),
                SqlError::Input { .. }
                | SqlError::IntegerInput { .. }
                | SqlError::FloatInput { .. }
                | SqlError::Temporal(_)
                | SqlError::Interval(_),
            ) => e.at(v.span.start),
            _ => e,
        })?);
    }
    Ok(full)
}

pub(super) fn update(update: &Update, lookup: Lookup<'_>) -> Result<Command, SqlError> {
    let Update {
        update_token: _,
        optimizer_hints,
        table,
        on_cluster,
        assignments,
        from,
        selection,
        returning,
        output,
        or,
        order_by,
        limit,
        settings,
    } = update;
    reject(&[
        (!optimizer_hints.is_empty(), "optimizer hints"),
        (on_cluster.is_some(), "ON CLUSTER"),
        (from.is_some(), "UPDATE ... FROM"),
        (returning.is_some(), "RETURNING"),
        (output.is_some(), "OUTPUT"),
        (or.is_some(), "UPDATE OR"),
        (!order_by.is_empty(), "ORDER BY in UPDATE"),
        (limit.is_some(), "LIMIT in UPDATE"),
        (settings.is_some(), "SETTINGS"),
    ])?;
    let desc = row_table(bind_target(table)?, lookup)?;
    let columns = list_columns(&desc);
    let mut sets = Vec::with_capacity(assignments.len());
    for Assignment { target, value } in assignments {
        let AssignmentTarget::ColumnName(name) = target else {
            return Err(unsupported("assigning a tuple of columns"));
        };
        let name = object_name(name)?;
        let index = find_column(&desc, &name)?;
        if sets.iter().any(|(i, _)| *i == index) {
            return Err(SqlError::MultipleAssignments(name));
        }
        let value = Exprs::row(&columns, "UPDATE").bind_as(value, desc.columns[index].ty)?;
        sets.push((index, assignment(&desc, index, value)?));
    }
    // Validate the assignment list before checking whether its keys can move.
    if sets.iter().any(|(index, _)| desc.primary_key.contains(index)) {
        return Err(unsupported("updating a primary key"));
    }
    let filter = bind_filter(selection.as_ref(), &columns)?;
    Ok(Command::Update { table: desc.name, sets, filter })
}

pub(super) fn delete(delete: &Delete, lookup: Lookup<'_>) -> Result<Command, SqlError> {
    let Delete {
        delete_token: _,
        optimizer_hints,
        tables,
        from,
        on_cluster,
        using,
        selection,
        returning,
        output,
        order_by,
        limit,
        settings,
    } = delete;
    reject(&[
        (!optimizer_hints.is_empty(), "optimizer hints"),
        (!tables.is_empty(), "multi-table DELETE"),
        (on_cluster.is_some(), "ON CLUSTER"),
        (using.is_some(), "DELETE ... USING"),
        (returning.is_some(), "RETURNING"),
        (output.is_some(), "OUTPUT"),
        (!order_by.is_empty(), "ORDER BY in DELETE"),
        (limit.is_some(), "LIMIT in DELETE"),
        (settings.is_some(), "SETTINGS"),
    ])?;
    let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = from;
    let [table] = from.as_slice() else {
        return Err(unsupported("DELETE from more than one table"));
    };
    let desc = row_table(bind_target(table)?, lookup)?;
    let columns = list_columns(&desc);
    let filter = bind_filter(selection.as_ref(), &columns)?;
    Ok(Command::Delete { table: desc.name, filter })
}

/// The plain table name an UPDATE or DELETE targets.
fn bind_target(table: &TableWithJoins) -> Result<&ObjectName, SqlError> {
    let TableWithJoins { relation, joins } = table;
    if !joins.is_empty() {
        return Err(unsupported("joins in UPDATE or DELETE"));
    }
    match relation {
        TableFactor::Table { name, alias: None, args: None, .. } => Ok(name),
        _ => Err(unsupported("UPDATE or DELETE targets other than a plain table")),
    }
}

fn bind_filter(selection: Option<&Expr>, columns: &Scope<'_>) -> Result<Option<LExpr>, SqlError> {
    let Some(pred) = selection else {
        return Ok(None);
    };
    let pred = Exprs::row(columns, "WHERE").bind_as(pred, LType::Bool)?;
    boolean("WHERE", &pred)?;
    Ok(Some(pred))
}

fn list_columns(desc: &TableDesc) -> Scope<'static> {
    Scope::table(&desc.name, desc.columns.iter().map(|c| (c.name.clone(), c.ty)))
}

fn find_column(desc: &TableDesc, name: &str) -> Result<usize, SqlError> {
    desc.columns
        .iter()
        .position(|c| c.name == name)
        .ok_or_else(|| SqlError::UnknownColumn(name.to_owned()))
}

/// pgx's simple protocol sends parameters as quoted literals. Resolve only
/// literals of a known target type. Expressions must already match the column.
pub(crate) fn assignment(desc: &TableDesc, index: usize, value: LExpr) -> Result<LExpr, SqlError> {
    let column = &desc.columns[index];
    if matches!(column.default, Some(crate::catalog::ColumnDefault::Generated(_))) {
        return Err(SqlError::Generated(column.name.clone()));
    }
    if column.ty == LType::Text
        && (value.ty().is_integer()
            || value.ty().is_float()
            || matches!(value.ty(), LType::Bool | LType::Uuid | LType::Date))
    {
        return Ok(LExpr::Cast { expr: Box::new(value), ty: LType::Text });
    }
    if (column.ty.is_float()
        || column.ty == LType::Numeric
        || (column.ty.is_integer() && value.ty().is_float()))
        && (value.ty().is_integer() || value.ty().is_float() || value.ty() == LType::Numeric)
        && value.ty() != column.ty
    {
        return Ok(LExpr::Cast { expr: Box::new(value), ty: column.ty });
    }
    if column.ty == LType::Oid && value.ty().is_integer() {
        return Ok(LExpr::Cast { expr: Box::new(value), ty: column.ty });
    }
    if matches!(column.ty, LType::Bit(_) | LType::VarBit(_))
        && (matches!(value.ty(), LType::Bit(_) | LType::VarBit(_))
            || matches!(value, LExpr::Lit(Literal::Text(_))))
    {
        return Ok(LExpr::Bit { op: crate::bits::BitOp::Assign(column.ty), args: vec![value] });
    }
    if matches!(
        (value.ty().base(), column.ty.base()),
        (LType::Time(_) | LType::Timetz(_), LType::Time(_) | LType::Timetz(_))
            | (LType::Timestamp | LType::Timestamptz, LType::Date)
            | (LType::Date | LType::Timestamp, LType::Timestamptz)
            | (LType::Date | LType::Timestamptz, LType::Timestamp)
    ) {
        return Ok(LExpr::Cast { expr: Box::new(value), ty: column.ty });
    }
    if value.ty() == LType::Unknown
        || value.ty().base() == column.ty.base()
        || (column.ty.is_integer() && value.ty().is_integer())
    {
        return Ok(value);
    }
    if let LExpr::Lit(Literal::Text(s)) = &value {
        let invalid = || SqlError::InvalidText(column.ty);
        let literal = match column.ty {
            ty if ty.is_integer() => Some(Literal::Int(crate::catalog::integer_text(s, ty)?)),
            LType::Bytea => Some(Literal::Bytes(
                hex::decode(s.strip_prefix("\\x").ok_or_else(invalid)?).map_err(|_| invalid())?,
            )),
            LType::Real
            | LType::Double
            | LType::Numeric
            | LType::Bool
            | LType::Interval
            | LType::Time(_)
            | LType::Timetz(_)
            | LType::Date
            | LType::Oid
            | LType::Uuid
            | LType::Timestamp
            | LType::Timestamptz
            | LType::TimestampPrecision { .. } => {
                return crate::input::constant(s, column.ty);
            }
            _ => None,
        };
        if let Some(literal) = literal {
            return Ok(LExpr::Lit(literal));
        }
    }
    Err(SqlError::DatatypeMismatch {
        column: column.name.clone(),
        expected: column.ty,
        found: value.ty(),
    })
}
