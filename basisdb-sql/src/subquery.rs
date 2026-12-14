//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Resolve independent scalar queries in a WHERE predicate on the same
//! snapshot as their outer query. The inner binder sees only its own columns.

use std::borrow::Cow;

use basisdb_mvcc::Value;
use sqlparser::ast::{Expr, SetExpr, Statement, Value as SqlValue};

use crate::logical::LType;
use crate::rows::RowError;
use crate::serve::ServeError;
use crate::session::Output;

pub(crate) fn resolve(
    statement: &Statement,
    mut evaluate: impl FnMut(&Statement) -> Result<Output, ServeError>,
) -> Result<Cow<'_, Statement>, ServeError> {
    let mut result = Cow::Borrowed(statement);
    if let Statement::Query(query) = statement
        && let SetExpr::Select(select) = query.body.as_ref()
        && select.selection.as_ref().is_some_and(has_subquery)
        && let Statement::Query(query) = result.to_mut()
        && let SetExpr::Select(select) = query.body.as_mut()
        && let Some(pred) = &mut select.selection
    {
        substitute(pred, &mut evaluate)?;
    }
    Ok(result)
}

fn has_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) => true,
        Expr::Nested(inner) => has_subquery(inner),
        Expr::BinaryOp { left, right, .. } => has_subquery(left) || has_subquery(right),
        _ => false,
    }
}

fn substitute(
    expr: &mut Expr,
    evaluate: &mut impl FnMut(&Statement) -> Result<Output, ServeError>,
) -> Result<(), ServeError> {
    match expr {
        Expr::Nested(inner) => substitute(inner, evaluate)?,
        Expr::BinaryOp { left, right, .. } => {
            substitute(left, evaluate)?;
            substitute(right, evaluate)?;
        }
        Expr::Subquery(query) => {
            let output = evaluate(&Statement::Query(query.clone()))?;
            *expr = Expr::Value(scalar(output)?.into());
        }
        _ => {}
    }
    Ok(())
}

/// Substitute an AST literal, never interpolate a stored value into SQL.
fn scalar(output: Output) -> Result<SqlValue, RowError> {
    let Output::Rows { columns, mut rows } = output else {
        return Err(RowError::Unsupported("scalar query without a result set".into()));
    };
    let [(_, ty)] = columns.as_slice() else {
        return Err(RowError::Unsupported("multiple columns in a scalar query".into()));
    };
    if rows.len() > 1 {
        return Err(RowError::Unsupported("multiple rows in a scalar query".into()));
    }
    match (ty, rows.pop().and_then(|mut row| row.pop())) {
        (LType::Text, Some(Value::Str(s))) => Ok(SqlValue::SingleQuotedString(s)),
        (ty, Some(Value::Int(n))) if ty.is_integer() => Ok(SqlValue::Number(n.to_string(), false)),
        (LType::Bool, Some(Value::Bool(b))) => Ok(SqlValue::Boolean(b)),
        (_, None | Some(Value::Null)) => Ok(SqlValue::Null),
        _ => Err(RowError::Unsupported(format!("scalar query of type {ty}"))),
    }
}
