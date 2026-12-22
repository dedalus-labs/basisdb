//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Stored expressions are bound once per statement, against the same
//! descriptor used to write rows. They never read another table.
use sqlparser::{
    ast::{Expr, visit_expressions},
    dialect::PostgreSqlDialect,
    parser::Parser,
    tokenizer::Token,
};
use std::ops::ControlFlow;

use super::{expr::Exprs, object_name, scope::Scope};
use crate::catalog::{ColumnDefault, TableDesc};
use crate::error::{SqlError, unsupported};
use crate::logical::LExpr;
use crate::rows::{self, RowError};

pub(crate) struct Generated(Vec<(usize, LExpr)>);

impl Generated {
    pub(crate) fn bind(table: &TableDesc) -> Result<Self, SqlError> {
        let mut fields = Vec::new();
        for (index, col) in table.columns.iter().enumerate() {
            let Some(ColumnDefault::Generated(sql)) = &col.default else { continue };
            let scope = Scope::table(
                &table.name,
                table.columns.iter().map(|c| (c.name.clone(), c.ty.base())),
            );
            let expr = parse(sql)?;
            let bound = Exprs::row(&scope, "GENERATED").bind(&expr)?;
            if bound.ty() != col.ty {
                return Err(SqlError::DatatypeMismatch {
                    column: col.name.clone(),
                    expected: col.ty,
                    found: bound.ty(),
                });
            }
            fields.push((index, validate(bound, table)?));
        }
        Ok(Self(fields))
    }

    pub(crate) fn apply(&self, row: &mut [basisdb_mvcc::Value]) -> Result<(), RowError> {
        for (column, expr) in &self.0 {
            row[*column] = rows::eval(expr, row)?;
        }
        Ok(())
    }
}

fn parse(sql: &str) -> Result<Expr, SqlError> {
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(sql)
        .map_err(|e| SqlError::Syntax(e.to_string()))?;
    let expr = parser.parse_expr().map_err(|e| SqlError::Syntax(e.to_string()))?;
    if parser.next_token().token != Token::EOF {
        return Err(unsupported("trailing text after a generated expression"));
    }
    // Validate the AST before binding. Stable functions such as now() have
    // already become constants by the time we see the logical expression.
    let status = visit_expressions(&expr, |node| match node {
        Expr::Value(_)
        | Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Nested(_)
        | Expr::BinaryOp { .. }
        | Expr::UnaryOp { .. }
        | Expr::Cast { .. } => ControlFlow::Continue(()),
        Expr::Function(f) if object_name(&f.name).as_deref() == Ok("encode") => {
            ControlFlow::Continue(())
        }
        _ => ControlFlow::Break(()),
    });
    if status.is_break() {
        return Err(unsupported("non-immutable generated expression"));
    }
    Ok(expr)
}

fn validate(expr: LExpr, table: &TableDesc) -> Result<LExpr, SqlError> {
    match &expr {
        LExpr::Column { index, .. }
            if matches!(table.columns[*index].default, Some(ColumnDefault::Generated(_))) =>
        {
            return Err(unsupported("reference to a generated column"));
        }
        LExpr::Cast {
            ty:
                crate::logical::LType::Timestamp
                | crate::logical::LType::Timestamptz
                | crate::logical::LType::Date,
            ..
        } => return Err(unsupported("session-dependent cast in a generated column")),
        _ => {}
    }
    expr.try_map_children(|e| validate(e, table))
}
