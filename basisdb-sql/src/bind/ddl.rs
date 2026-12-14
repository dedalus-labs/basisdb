//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds `CREATE TABLE` and `DROP TABLE`.

use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::ast::{
    ColumnDef, ColumnOption, ColumnOptionDef, CreateTable, DataType, Expr, GeneratedAs, ObjectName,
    ObjectType, PrimaryKeyConstraint, Statement, TableConstraint, TimezoneInfo,
};

use super::{ident_name, object_name};
use crate::catalog::{ColumnDefault, ColumnDesc, TableDesc};
use crate::error::{SqlError, unsupported};
use crate::logical::{Command, LExpr, LType, Literal};

/// The longest name Postgres keeps without truncating.
const MAX_NAME: usize = 63;

pub(super) fn create(create: &CreateTable) -> Result<Command, SqlError> {
    // Refuse any unhandled clause even if the parser accepts it.
    let plain = CreateTableBuilder::new(create.name.clone())
        .columns(create.columns.clone())
        .constraints(create.constraints.clone())
        .build();
    if *create != plain {
        return Err(unsupported("CREATE TABLE clauses other than a column list"));
    }
    let name = check_table_name(&create.name)?;
    let mut columns = Vec::with_capacity(create.columns.len());
    let mut primary_key = Vec::new();
    for (index, def) in create.columns.iter().enumerate() {
        let (column, primary) = bind_column(def)?;
        if columns.iter().any(|c: &ColumnDesc| c.name == column.name) {
            return Err(SqlError::DuplicateColumn(column.name));
        }
        if primary {
            if !primary_key.is_empty() {
                return Err(SqlError::InvalidTableDefinition(format!(
                    "Table {name} declares more than one primary key."
                )));
            }
            primary_key.push(index);
        }
        columns.push(column);
    }
    for constraint in &create.constraints {
        let TableConstraint::PrimaryKey(PrimaryKeyConstraint {
            name: None,
            index_name: None,
            index_type: None,
            columns: parts,
            include,
            index_options,
            characteristics: None,
        }) = constraint
        else {
            return Err(unsupported(format!("table constraint {constraint}")));
        };
        if !primary_key.is_empty() || !include.is_empty() || !index_options.is_empty() {
            return Err(SqlError::InvalidTableDefinition(format!(
                "Invalid primary key for {name}."
            )));
        }
        for part in parts {
            let Expr::Identifier(id) = &part.column.expr else {
                return Err(unsupported("primary key expression"));
            };
            if *part != sqlparser::ast::IndexColumn::from(id.clone()) {
                return Err(unsupported("primary key modifiers"));
            }
            let column = ident_name(id);
            let index = columns
                .iter()
                .position(|c| c.name == column)
                .ok_or_else(|| SqlError::UnknownColumn(column.clone()))?;
            if primary_key.contains(&index) {
                return Err(SqlError::DuplicateColumn(column));
            }
            primary_key.push(index);
        }
    }
    for &idx in &primary_key {
        let column = &mut columns[idx];
        if !column.ty.is_integer() && column.ty != LType::Text {
            return Err(unsupported(format!("a primary key of type {}", column.ty)));
        }
        column.not_null = true;
    }
    Ok(Command::CreateTable(TableDesc { name, columns, primary_key }))
}

pub(super) fn drop(statement: &Statement) -> Result<Command, SqlError> {
    let Statement::Drop {
        object_type,
        if_exists,
        names,
        cascade,
        restrict,
        purge,
        temporary,
        table,
    } = statement
    else {
        return Err(unsupported("this statement"));
    };
    if *object_type != ObjectType::Table
        || *if_exists
        || *cascade
        || *restrict
        || *purge
        || *temporary
        || table.is_some()
    {
        return Err(unsupported(format!("the statement {statement}")));
    }
    let [name] = names.as_slice() else {
        return Err(unsupported("dropping more than one table"));
    };
    Ok(Command::DropTable { name: object_name(name)? })
}

/// A table name keys its rows, so it is limited to what needs no escaping.
fn check_table_name(name: &ObjectName) -> Result<String, SqlError> {
    let name = object_name(name)?;
    let mut chars = name.chars();
    let first = chars.next().is_some_and(|c| c.is_ascii_lowercase() || c == '_');
    let rest = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if !first || !rest || name.len() > MAX_NAME {
        return Err(SqlError::InvalidName(name));
    }
    Ok(name)
}

/// A column and whether it is the primary key, which implies NOT NULL.
pub(crate) fn bind_column(def: &ColumnDef) -> Result<(ColumnDesc, bool), SqlError> {
    let mut max_chars = None;
    let ty = match &def.data_type {
        DataType::BigInt(None) | DataType::Int8(None) => LType::Int,
        DataType::Int(None) | DataType::Integer(None) | DataType::Int4(None) => LType::Int4,
        DataType::SmallInt(None) | DataType::Int2(None) => LType::Int2,
        DataType::Text | DataType::Varchar(None) => LType::Text,
        DataType::Varchar(Some(sqlparser::ast::CharacterLength::IntegerLength {
            length,
            unit: None,
        })) if (1..=10_485_760).contains(length) => {
            max_chars = Some(u32::try_from(*length).map_err(|_| unsupported("varchar length"))?);
            LType::Text
        }
        DataType::Boolean | DataType::Bool => LType::Bool,
        DataType::Bytea => LType::Bytea,
        DataType::Timestamp(None, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => {
            LType::Timestamptz
        }
        DataType::Timestamp(None, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            LType::Timestamp
        }
        other => return Err(unsupported(format!("the column type {other}"))),
    };
    let mut not_null = false;
    let mut default = None;
    let mut primary = false;
    for ColumnOptionDef { name, option } in &def.options {
        if name.is_some() {
            return Err(unsupported("named column constraints"));
        }
        match option {
            ColumnOption::Generated {
                generated_as: GeneratedAs::ByDefault,
                sequence_options,
                generation_expr: None,
                generation_expr_mode: None,
                generated_keyword: true,
            } if ty.is_integer()
                && default.is_none()
                && sequence_options.as_ref().is_none_or(Vec::is_empty) =>
            {
                default = Some(ColumnDefault::Identity);
                not_null = true;
            }
            ColumnOption::Default(expr) if default.is_none() => {
                let e = super::expr::Exprs::row(&super::scope::Scope::default(), "DEFAULT")
                    .bind(expr)?;
                default = Some(match (ty, e) {
                    (LType::Text, LExpr::Lit(Literal::Text(s))) => ColumnDefault::Text(s),
                    (LType::Timestamp | LType::Timestamptz, LExpr::Lit(Literal::Timestamp(_)))
                        if matches!(expr,Expr::Function(func) if object_name(&func.name)? == "now") =>
                    {
                        ColumnDefault::Now
                    }
                    _ => return Err(unsupported(format!("column default {expr}"))),
                });
            }
            ColumnOption::NotNull => not_null = true,
            ColumnOption::Null => {}
            ColumnOption::PrimaryKey(PrimaryKeyConstraint {
                name: None,
                index_name: None,
                index_type: None,
                columns,
                include,
                index_options,
                characteristics: None,
            }) if columns.is_empty() && include.is_empty() && index_options.is_empty() => {
                primary = true;
                not_null = true;
            }
            other => return Err(unsupported(format!("the column option {other}"))),
        }
    }
    Ok((ColumnDesc { name: ident_name(&def.name), ty, not_null, default, max_chars }, primary))
}
