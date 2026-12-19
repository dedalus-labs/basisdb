//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The left operand supplies output names. Each slot has one bound type.

use sqlparser::ast::{SetOperator, SetQuantifier, Values};

use super::expr::{Exprs, coerce, unify};
use super::scope::Scope;
use crate::error::{SqlError, unsupported};
use crate::logical::{LExpr, LType, Logical, SetOp};

fn merge(types: &mut [LType], row: impl ExactSizeIterator<Item = LType>) -> Result<(), SqlError> {
    if types.len() != row.len() {
        return Err(SqlError::Syntax("Inconsistent row widths".into()));
    }
    for (ty, next) in types.iter_mut().zip(row) {
        let common = unify("set operation", *ty, next)?;
        if common == LType::Json
            || (common == LType::Numeric && *ty != next && ![*ty, next].contains(&LType::Unknown))
        {
            return Err(unsupported("set operations across these types"));
        }
        *ty = common;
    }
    Ok(())
}

fn output(names: impl Iterator<Item = String>, types: Vec<LType>) -> Vec<(String, LExpr)> {
    names
        .zip(types)
        .enumerate()
        .map(|(index, (name, ty))| {
            let ty = if ty == LType::Unknown { LType::Text } else { ty };
            (name, LExpr::Column { index, ty })
        })
        .collect()
}

pub(super) fn combine(
    left: Logical,
    right: Logical,
    op: SetOperator,
    quantifier: SetQuantifier,
) -> Result<Logical, SqlError> {
    let op = match op {
        SetOperator::Union => SetOp::Union,
        SetOperator::Except => SetOp::Except,
        SetOperator::Intersect => SetOp::Intersect,
        SetOperator::Minus => return Err(unsupported("this set operator")),
    };
    let all = match quantifier {
        SetQuantifier::None | SetQuantifier::Distinct => false,
        SetQuantifier::All => true,
        _ => return Err(unsupported("set operations by name")),
    };
    let mut types = left.columns().iter().map(|(_, e)| e.ty()).collect::<Vec<_>>();
    merge(&mut types, right.columns().iter().map(|(_, e)| e.ty()))?;
    let left = coerce_output(left, &types);
    let right = coerce_output(right, &types);
    let columns = output(left.columns().iter().map(|(n, _)| n.clone()), types);
    Ok(Logical::Set { left: Box::new(left), right: Box::new(right), op, all, columns })
}

fn coerce_output(plan: Logical, types: &[LType]) -> Logical {
    if !plan.columns().iter().zip(types).any(|((_, e), ty)| e.ty() != *ty) {
        return plan;
    }
    let exprs = plan
        .columns()
        .iter()
        .zip(types)
        .enumerate()
        .map(|(index, ((name, e), &target))| {
            let mut expr = LExpr::Column { index, ty: e.ty() };
            coerce(&mut expr, target);
            (name.clone(), expr)
        })
        .collect();
    Logical::Project { input: Box::new(plan), exprs }
}

pub(super) fn values(values: &Values, scope: &Scope<'_>) -> Result<Logical, SqlError> {
    let Values { rows, explicit_row: false, value_keyword: false } = values else {
        return Err(unsupported("this form of VALUES"));
    };
    let first = rows.first().ok_or_else(|| SqlError::Syntax("Empty VALUES".into()))?;
    let mut types = vec![LType::Unknown; first.len()];
    let mut bound = Vec::with_capacity(rows.len());
    for row in rows {
        let exprs = row
            .iter()
            .map(|expr| Exprs::row(scope, "VALUES").bind(expr))
            .collect::<Result<Vec<_>, _>>()?;
        // An undecorated string takes its column type from the other
        // rows of VALUES. Explicit text casts retain their declared type.
        merge(
            &mut types,
            exprs.iter().map(|e| match e {
                LExpr::Lit(crate::logical::Literal::Text(_)) => LType::Unknown,
                _ => e.ty(),
            }),
        )?;
        bound.push(exprs);
    }
    for (index, ty) in types.iter_mut().enumerate() {
        if *ty == LType::Unknown
            && bound
                .iter()
                .any(|row| matches!(&row[index], LExpr::Lit(crate::logical::Literal::Text(_))))
        {
            *ty = LType::Text;
        }
        for row in &mut bound {
            if let LExpr::Lit(crate::logical::Literal::Text(text)) = &row[index]
                && *ty != LType::Text
            {
                row[index] = crate::input::constant(text, *ty)?;
            }
            coerce(&mut row[index], *ty);
        }
    }
    let columns = output((1..).map(|i| format!("column{i}")), types);
    Ok(Logical::Values { rows: bound, columns })
}

/// In scalar position the parser classifies a parenthesized VALUES list
/// as a function followed by tuple elements. Only the unquoted keyword
/// can introduce a row constructor here.
pub(super) fn inline(
    items: &[sqlparser::ast::Expr],
    outer: &Scope<'_>,
) -> Result<Option<LExpr>, SqlError> {
    use sqlparser::ast::{
        Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
        ObjectNamePart, Parens,
    };
    let Some((
        Expr::Function(Function {
            name,
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args:
                FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args,
                    clauses,
                }),
            within_group,
            filter: None,
            null_treatment: None,
            over: None,
        }),
        rest,
    )) = items.split_first()
    else {
        return Ok(None);
    };
    let [ObjectNamePart::Identifier(id)] = name.0.as_slice() else { return Ok(None) };
    if id.quote_style.is_some()
        || !id.value.eq_ignore_ascii_case("values")
        || !clauses.is_empty()
        || !within_group.is_empty()
    {
        return Ok(None);
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(first))] = args.as_slice() else {
        return Err(SqlError::Syntax("Scalar VALUES needs one column".into()));
    };
    let mut rows = vec![Parens::with_empty_span(vec![first.clone()])];
    for item in rest {
        let Expr::Nested(value) = item else {
            return Err(SqlError::Syntax("Expected a single-column VALUES row".into()));
        };
        rows.push(Parens::with_empty_span(vec![(**value).clone()]));
    }
    let scope = Scope { outer: Some(outer), lookup: outer.lookup, ..Scope::default() };
    let query = values(&Values { rows, explicit_row: false, value_keyword: false }, &scope)?;
    Ok(Some(LExpr::Scalar { ty: query.columns()[0].1.ty(), query: Box::new(query) }))
}
