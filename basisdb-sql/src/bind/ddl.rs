//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds `CREATE TABLE` and `DROP TABLE`.

use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::ast::{
    AlterTableOperation, ColumnDef, ColumnOption, ColumnOptionDef, CreateTable, DataType,
    ObjectName, ObjectType, PrimaryKeyConstraint, Statement, TableConstraint,
};

use super::{ident_name, object_name};
use crate::catalog::{ColumnDesc, TableDesc};
use crate::error::{SqlError, unsupported};
use crate::logical::{Command, LType};

/// The longest name Postgres keeps without truncating.
const MAX_NAME: usize = 63;

pub(super) fn create(create: &CreateTable) -> Result<Command, SqlError> {
    let mut plain =
        CreateTableBuilder::new(create.name.clone()).columns(create.columns.clone()).build();
    plain.constraints.clone_from(&create.constraints);
    if *create != plain {
        return Err(unsupported("CREATE TABLE clauses other than columns and a primary key"));
    }
    let name = check_table_name(&create.name)?;
    let mut columns = Vec::with_capacity(create.columns.len());
    let mut primary_key = Vec::new();
    for (index, def) in create.columns.iter().enumerate() {
        let (mut column, primary) = bind_column(def)?;
        column.field = (index + 1).to_string();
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
    match create.constraints.as_slice() {
        [] => {}
        [TableConstraint::PrimaryKey(key)]
            if primary_key.is_empty()
                && key.name.is_none()
                && key.index_name.is_none()
                && key.index_type.is_none()
                && key.include.is_empty()
                && key.index_options.is_empty()
                && key.characteristics.is_none() =>
        {
            for column in &key.columns {
                if column.operator_class.is_some()
                    || column.column.options != sqlparser::ast::OrderByOptions::default()
                    || column.column.with_fill.is_some()
                {
                    return Err(unsupported("a primary key ordering or operator class"));
                }
                let sqlparser::ast::Expr::Identifier(column) = &column.column.expr else {
                    return Err(unsupported("a primary key expression"));
                };
                let column = ident_name(column);
                let index = columns
                    .iter()
                    .position(|c| c.name == column)
                    .ok_or_else(|| SqlError::UnknownColumn(column.clone()))?;
                if primary_key.contains(&index) {
                    return Err(SqlError::DuplicateColumn(column));
                }
                columns[index].not_null = true;
                primary_key.push(index);
            }
        }
        _ => return Err(unsupported("table constraints other than one plain primary key")),
    }
    let next_field = i64::try_from(columns.len()).map_err(|_| unsupported("too many columns"))? + 1;
    Ok(Command::CreateTable(TableDesc { name, id: 0, next_field, columns, primary_key }))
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
fn bind_column(def: &ColumnDef) -> Result<(ColumnDesc, bool), SqlError> {
    let ty = match &def.data_type {
        DataType::BigInt(None)
        | DataType::Int(None)
        | DataType::Integer(None)
        | DataType::Int8(None) => LType::Int,
        DataType::Text | DataType::Varchar(None) => LType::Text,
        DataType::Boolean | DataType::Bool => LType::Bool,
        other => return Err(unsupported(format!("the column type {other}"))),
    };
    let mut not_null = false;
    let mut primary = false;
    for ColumnOptionDef { name, option } in &def.options {
        if name.is_some() {
            return Err(unsupported("named column constraints"));
        }
        match option {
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
    Ok((
        ColumnDesc {
            name: ident_name(&def.name),
            field: String::new(),
            sql_type: def.data_type.to_string(),
            ty,
            not_null,
        },
        primary,
    ))
}

pub(super) fn alter(alter: &sqlparser::ast::AlterTable) -> Result<Command, SqlError> {
    use sqlparser::ast::RenameTableNameKind;
    if alter.if_exists
        || alter.only
        || alter.location.is_some()
        || alter.on_cluster.is_some()
        || alter.table_type.is_some()
    {
        return Err(unsupported("ALTER TABLE modifiers"));
    }
    let name = object_name(&alter.name)?;
    match alter.operations.as_slice() {
        [AlterTableOperation::RenameTable { table_name: RenameTableNameKind::To(new) }] => {
            Ok(Command::RenameTable { name, new: check_table_name(new)? })
        }
        [AlterTableOperation::RenameColumn { old_column_name, new_column_name }] => {
            Ok(Command::RenameColumn {
                name,
                old: ident_name(old_column_name),
                new: ident_name(new_column_name),
            })
        }
        _ => Err(unsupported("ALTER TABLE operations other than renaming a table or column")),
    }
}
