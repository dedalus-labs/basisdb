//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds a parsed statement to the logical IR against the tables `lookup`
//! names.
//!
//! Every AST field the binder does not read is checked to be at its default,
//! so syntax it does not understand is refused instead of ignored.

use sqlparser::ast::{Expr, Ident, ObjectName, ObjectNamePart, Statement};

use crate::catalog::TableSchema;
use crate::error::{SqlError, unsupported};
use crate::logical::Command;

mod common;
pub(crate) mod ddl;
mod dml;
pub(crate) use dml::{assignment, bind_targets};
mod expr;
pub(crate) mod generated;
pub(crate) mod parameters;
pub(crate) mod query;
mod scope;
mod sets;
mod validation;

tokio::task_local! {
    // Every expression in a statement sees the same transaction start.
    pub(crate) static START: i64;
}

/// Resolves a table name to its schema, or `None` when no such table exists.
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<TableSchema>;

/// Binds `statement`, resolving the tables it names through `lookup`.
pub fn bind(statement: &Statement, lookup: Lookup<'_>) -> Result<Command, SqlError> {
    START.sync_scope(crate::time::now_micros(), || bind_scoped(statement, lookup))
}

pub(crate) fn bind_scoped(statement: &Statement, lookup: Lookup<'_>) -> Result<Command, SqlError> {
    // Only the catalog boundary consults search_path. Common-table names
    // and catalog relations resolve in their own lexical scopes first.
    let public = crate::settings::current().search_path.public();
    let lookup: Lookup<'_> = &|name| match name.strip_prefix("public.") {
        Some(name) => lookup(name),
        None if public => lookup(name),
        None => None,
    };
    match statement {
        Statement::Query(query) => query::statement(query, lookup).map(Command::Query),
        Statement::Explain { .. } => crate::explain::bind(statement, lookup),
        Statement::CreateTable(create) => ddl::create(create),
        Statement::Drop { .. } => ddl::drop(statement),
        // sqlparser shares trigger nodes across dialects. PostgreSQL
        // requires a timing, an executable routine and a target table.
        // Only a valid PostgreSQL form can be an unsupported feature.
        Statement::CreateTrigger(trigger)
            if trigger.period.is_none() || trigger.exec_body.is_none() =>
        {
            Err(SqlError::Syntax(
                "expected trigger timing and EXECUTE FUNCTION or PROCEDURE".into(),
            ))
        }
        Statement::DropTrigger(trigger) if trigger.table_name.is_none() => {
            Err(SqlError::Syntax("expected ON and a table name after the trigger name".into()))
        }
        Statement::CreateTrigger(_) => Err(unsupported("CREATE TRIGGER")),
        Statement::DropTrigger(_) => Err(unsupported("DROP TRIGGER")),
        Statement::Insert(insert) => dml::insert(insert, lookup),
        Statement::Update(update) => dml::update(update, lookup),
        Statement::Delete(delete) => dml::delete(delete, lookup),
        _ => Err(unsupported("this statement")),
    }
}

/// A routine expression can resolve only its argument and local slots.
pub(crate) fn routine_scalar(
    expr: &Expr,
    frame: &[String],
) -> Result<crate::logical::LExpr, SqlError> {
    let scope =
        scope::Scope::table("", frame.iter().map(|s| (s.clone(), crate::logical::LType::Text)));
    expr::Exprs::row(&scope, "routine").bind(expr)
}

/// The schema of the table `name` names.
fn table(name: &ObjectName, lookup: Lookup<'_>) -> Result<(String, TableSchema), SqlError> {
    let (table, qualified) = relation_parts(name)?;
    let schema = if qualified { lookup(&format!("public.{table}")) } else { lookup(&table) };
    let schema = schema.ok_or_else(|| SqlError::UnknownTable(name.to_string()))?;
    Ok((table, schema))
}

/// The row table `name` names. Document tables take no writes.
fn row_table(name: &ObjectName, lookup: Lookup<'_>) -> Result<crate::catalog::TableDesc, SqlError> {
    match table(name, lookup)? {
        (_, TableSchema::Rows(desc)) => Ok(desc),
        (table, TableSchema::Common(_)) => Err(SqlError::ReadOnlyView(table)),
        (table, TableSchema::Documents) => {
            Err(unsupported(format!("writes to the document table {table}")))
        }
    }
}

/// Public is the only writable schema. Keep schema qualification distinct
/// from quoted identifiers that happen to contain a dot.
pub(crate) fn relation_parts(name: &ObjectName) -> Result<(String, bool), SqlError> {
    use ObjectNamePart::Identifier;
    match name.0.as_slice() {
        [Identifier(id)] if !id.value.contains('.') => Ok((ident_name(id), false)),
        [Identifier(schema), Identifier(id)]
            if ident_name(schema) == "public" && !id.value.contains('.') =>
        {
            Ok((ident_name(id), true))
        }
        _ => Err(SqlError::UnknownTable(name.to_string())),
    }
}

pub(crate) fn relation_name(name: &ObjectName) -> Result<String, SqlError> {
    let (table, qualified) = relation_parts(name)?;
    if qualified || crate::settings::current().search_path.public() {
        Ok(table)
    } else {
        Err(SqlError::UnknownTable(table))
    }
}

pub(crate) fn object_name(name: &ObjectName) -> Result<String, SqlError> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(id)] => Ok(ident_name(id)),
        _ => Err(unsupported(format!("the qualified name {name}"))),
    }
}

/// Postgres folds unquoted identifiers to lower case.
pub(crate) fn ident_name(id: &Ident) -> String {
    match id.quote_style {
        None => id.value.to_lowercase(),
        Some(_) => id.value.clone(),
    }
}

/// The name Postgres gives an unaliased select item.
fn column_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(id) => ident_name(id),
        Expr::CompoundIdentifier(parts) => {
            parts.last().map_or_else(|| "?column?".into(), ident_name)
        }
        Expr::Nested(inner) => column_name(inner),
        Expr::Function(func) => match func.name.0.last() {
            Some(ObjectNamePart::Identifier(id)) => ident_name(id),
            _ => "?column?".into(),
        },
        Expr::AtTimeZone { .. } => "timezone".into(),
        Expr::Extract { .. } => "extract".into(),
        Expr::Interval(_) => "interval".into(),
        Expr::Case { .. } => "case".into(),
        Expr::Position { .. } => "position".into(),
        Expr::Substring { .. } => "substring".into(),
        Expr::Overlay { .. } => "overlay".into(),
        Expr::TypedString(t) => type_label(&t.data_type),
        Expr::Cast { expr, data_type, .. } => match column_name(expr) {
            name if name == "?column?"
                || matches!(expr.as_ref(), Expr::Cast { .. } | Expr::TypedString(_)) =>
            {
                type_label(data_type)
            }
            name => name,
        },
        _ => "?column?".into(),
    }
}

fn type_label(data: &sqlparser::ast::DataType) -> String {
    use sqlparser::ast::DataType;
    match data {
        DataType::Bool | DataType::Boolean => "bool".into(),
        DataType::Time(
            _,
            sqlparser::ast::TimezoneInfo::WithTimeZone | sqlparser::ast::TimezoneInfo::Tz,
        ) => "timetz".into(),
        DataType::Time(..) => "time".into(),
        DataType::Timestamp(
            _,
            sqlparser::ast::TimezoneInfo::WithTimeZone | sqlparser::ast::TimezoneInfo::Tz,
        ) => "timestamptz".into(),
        DataType::Timestamp(..) => "timestamp".into(),
        DataType::BigInt(_) | DataType::Int8(_) => "int8".into(),
        DataType::Int(_) | DataType::Integer(_) | DataType::Int4(_) => "int4".into(),
        DataType::SmallInt(_) | DataType::Int2(_) => "int2".into(),
        DataType::Real | DataType::Float4 => "float4".into(),
        DataType::Float(_) | DataType::DoublePrecision | DataType::Float8 => {
            if matches!(crate::input::data_type(data), Ok(crate::logical::LType::Real)) {
                "float4".into()
            } else {
                "float8".into()
            }
        }
        DataType::Bit(_) => "bit".into(),
        DataType::VarBit(_) | DataType::BitVarying(_) => "varbit".into(),
        _ => data.to_string().to_ascii_lowercase(),
    }
}

fn reject(checks: &[(bool, &str)]) -> Result<(), SqlError> {
    match checks.iter().find(|(present, _)| *present) {
        Some((_, construct)) => Err(unsupported(*construct)),
        None => Ok(()),
    }
}
