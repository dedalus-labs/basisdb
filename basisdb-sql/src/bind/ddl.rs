//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds `CREATE TABLE` and `DROP TABLE`.

use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::ast::{
    ColumnDef, ColumnOption, ColumnOptionDef, CreateTable, DataType, Expr, GeneratedAs, ObjectName,
    ObjectType, PrimaryKeyConstraint, Statement, TableConstraint,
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
    let mut unique = Vec::new();
    let mut primary_key = Vec::new();
    for (index, def) in create.columns.iter().enumerate() {
        let (column, primary) = bind_column(def)?;
        if def.options.iter().any(|o| matches!(o.option, ColumnOption::Unique(_))) {
            unique.push(vec![column.name.clone()]);
        }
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
        let fields = constraint_columns(constraint, &columns)?;
        if matches!(constraint, TableConstraint::Unique(_)) {
            unique.push(fields.into_iter().map(|i| columns[i].name.clone()).collect());
        } else if primary_key.is_empty() {
            primary_key = fields;
        } else {
            return Err(SqlError::InvalidTableDefinition(format!(
                "Table {name} declares more than one primary key."
            )));
        }
    }
    validate_primary(&mut columns, &primary_key)?;
    let table = TableDesc { name, columns, primary_key };
    super::generated::Generated::bind(&table)?;
    Ok(Command::CreateTable { table, unique })
}

/// PRIMARY KEY and UNIQUE accept the same nonempty list of plain columns.
fn constraint_columns(
    constraint: &TableConstraint,
    columns: &[ColumnDesc],
) -> Result<Vec<usize>, SqlError> {
    let parts = match constraint {
        TableConstraint::ForeignKey(_) => return Err(unsupported("foreign key constraints")),
        TableConstraint::Unique(key) => {
            validate_unique(key)?;
            &key.columns
        }
        TableConstraint::PrimaryKey(PrimaryKeyConstraint {
            name: None,
            index_name: None,
            index_type: None,
            columns,
            include,
            index_options,
            characteristics: None,
        }) if include.is_empty() && index_options.is_empty() => columns,
        _ => return Err(unsupported(format!("table constraint {constraint}"))),
    };
    if parts.is_empty() {
        return Err(unsupported("empty key"));
    }
    let mut result = Vec::with_capacity(parts.len());
    for part in parts {
        let Expr::Identifier(id) = &part.column.expr else {
            return Err(unsupported("key expression"));
        };
        if *part != sqlparser::ast::IndexColumn::from(id.clone()) {
            return Err(unsupported("key modifiers"));
        }
        let name = ident_name(id);
        let i = columns
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| SqlError::UnknownColumn(name.clone()))?;
        if result.contains(&i) {
            return Err(SqlError::DuplicateColumn(name));
        }
        result.push(i);
    }
    Ok(result)
}

/// Every primary key component must be representable by the ordered key codec.
fn validate_primary(columns: &mut [ColumnDesc], primary_key: &[usize]) -> Result<(), SqlError> {
    for &idx in primary_key {
        let column = &mut columns[idx];
        if !column.ty.is_integer()
            && !column.ty.is_float()
            && !matches!(
                column.ty,
                LType::Text
                    | LType::Oid
                    | LType::Uuid
                    | LType::Time(_)
                    | LType::Date
                    | LType::Timestamp
                    | LType::Timestamptz
            )
        {
            return Err(unsupported(format!("a primary key of type {}", column.ty)));
        }
        column.not_null = true;
    }
    Ok(())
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
        || (*cascade && *restrict)
        || *purge
        || *temporary
        || table.is_some()
    {
        return Err(unsupported(format!("the statement {statement}")));
    }
    let names = names.iter().map(super::relation_name).collect::<Result<_, _>>()?;
    Ok(Command::DropTable { names, if_exists: *if_exists })
}

/// A table name keys its rows, so it is limited to what needs no escaping.
pub(crate) fn check_table_name(name: &ObjectName) -> Result<String, SqlError> {
    let (name, qualified) = super::relation_parts(name)?;
    if !qualified && !crate::settings::current().search_path.public() {
        return Err(SqlError::MissingSchema);
    }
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
    let serial = match &def.data_type {
        DataType::Custom(name, args) if args.is_empty() => match object_name(name)?.as_str() {
            "smallserial" | "serial2" => Some(LType::Int2),
            "serial" | "serial4" => Some(LType::Int4),
            "bigserial" | "serial8" => Some(LType::Int),
            _ => None,
        },
        _ => None,
    };
    let ty = match &def.data_type {
        DataType::Varchar(None) => LType::Text,
        DataType::Varchar(Some(sqlparser::ast::CharacterLength::IntegerLength {
            length,
            unit: None,
        })) if (1..=10_485_760).contains(length) => {
            max_chars = Some(u32::try_from(*length).map_err(|_| unsupported("varchar length"))?);
            LType::Text
        }
        other => match serial {
            Some(ty) => ty,
            None => crate::input::data_type(other)?,
        },
    };
    let mut not_null = serial.is_some();
    let mut default = serial.map(|_| ColumnDefault::Identity);
    let mut primary = false;
    for ColumnOptionDef { name, option } in &def.options {
        if matches!(option, ColumnOption::ForeignKey(_)) {
            return Err(unsupported("foreign key constraints"));
        }
        if name.is_some() {
            return Err(unsupported("named column constraints"));
        }
        match option {
            ColumnOption::Generated {
                generated_as: GeneratedAs::ExpStored,
                sequence_options: None,
                generation_expr: Some(expr),
                generation_expr_mode: Some(sqlparser::ast::GeneratedExpressionMode::Stored),
                generated_keyword: true,
            } if default.is_none() => {
                default = Some(ColumnDefault::Generated(expr.to_string()));
            }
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
                default = Some(bind_default(ty, expr)?);
            }
            ColumnOption::Unique(key) if key.columns.is_empty() => validate_unique(key)?,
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

/// A typed bit literal and an untyped string can store the same bits but
/// represent different expressions in the catalog.
fn bind_default(ty: LType, expr: &Expr) -> Result<ColumnDefault, SqlError> {
    let mut expr = expr;
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    let e = super::expr::Exprs::row(&super::scope::Scope::default(), "DEFAULT").bind(expr)?;
    Ok(match (ty, e) {
        (LType::Text, LExpr::Lit(Literal::Text(s))) => ColumnDefault::Text(s),
        (LType::Bit(_) | LType::VarBit(_), LExpr::Lit(Literal::Text(s))) => {
            ColumnDefault::Text(crate::bits::input(&s, ty)?)
        }
        (
            LType::Bit(_) | LType::VarBit(_),
            LExpr::Typed { value: Literal::Text(s), ty: LType::Bit(_) },
        ) => ColumnDefault::Bit(crate::bits::input(&s, ty)?),
        (
            LType::Text | LType::Timestamp | LType::Timestamptz,
            LExpr::Lit(Literal::Timestamp(_)),
        ) if matches!(expr, Expr::Function(func) if object_name(&func.name)? == "now") => {
            ColumnDefault::Now
        }
        _ => return Err(unsupported(format!("column default {expr}"))),
    })
}

fn validate_unique(key: &sqlparser::ast::UniqueConstraint) -> Result<(), SqlError> {
    if key.name.is_some()
        || key.index_name.is_some()
        || key.index_type.is_some()
        || !key.include.is_empty()
        || !key.index_options.is_empty()
        || key.characteristics.is_some()
        || matches!(key.nulls_distinct, sqlparser::ast::NullsDistinctOption::NotDistinct)
    {
        return Err(unsupported("unique constraint options"));
    }
    Ok(())
}
