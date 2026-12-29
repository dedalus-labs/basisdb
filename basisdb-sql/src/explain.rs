//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A non-executing view of the row plan. Scan selection is the same function
//! the executor calls. Operators that choose plans after reading data cannot
//! be described statically yet.

use basisdb_mvcc::Value;
use sqlparser::ast::{DescribeAlias, Expr, Statement, UtilityOption};

use crate::bind::{Lookup, query};
use crate::catalog::TableDesc;
use crate::error::{SqlError, unsupported};
use crate::logical::{CmpOp, Command, Function, LExpr, LType, Literal, Logical};
use crate::rows::{self, RowError};
use crate::session::Output;
use crate::write::Plan;

pub(crate) fn bind(statement: &Statement, lookup: Lookup<'_>) -> Result<Command, SqlError> {
    let Statement::Explain {
        describe_alias: DescribeAlias::Explain,
        analyze: false,
        verbose: false,
        query_plan: false,
        estimate: false,
        format: None,
        statement,
        options,
    } = statement
    else {
        return Err(unsupported("these EXPLAIN options"));
    };
    if let Some(options) = options {
        let [UtilityOption { name, arg: Some(Expr::Identifier(off)) }] = options.as_slice() else {
            return Err(unsupported("these EXPLAIN options"));
        };
        if !name.value.eq_ignore_ascii_case("costs") || !off.value.eq_ignore_ascii_case("off") {
            return Err(unsupported("these EXPLAIN options"));
        }
    }
    let Statement::Query(query) = statement.as_ref() else {
        return Err(unsupported("EXPLAIN on a write"));
    };
    query::bind(query, lookup).map(Command::Explain)
}

pub(crate) fn columns() -> Vec<(String, LType)> {
    vec![("QUERY PLAN".into(), LType::Text)]
}

pub(crate) fn describe(plan: &mut Plan<'_>, logical: &Logical) -> Result<Output, RowError> {
    let mut lines = vec![];
    if let Some(path) = crate::index::ordered(plan, logical)? {
        lines.push(path.label());
    } else {
        describe_node(plan, logical, &mut lines, 0)?;
    }
    let rows = lines.into_iter().map(|s| vec![Value::Str(s)]).collect();
    Ok(Output::Rows { columns: columns(), rows })
}

fn describe_node(
    plan: &mut Plan<'_>,
    logical: &Logical,
    out: &mut Vec<String>,
    depth: usize,
) -> Result<(), RowError> {
    let child = |name: &str, input: &Logical, out: &mut Vec<String>, plan: &mut Plan<'_>| {
        out.push(line(depth, name));
        describe_node(plan, input, out, depth + 1)
    };
    match logical {
        Logical::Unit => out.push(line(depth, "Result")),
        Logical::Values { .. } => out.push(line(depth, "Values Scan")),
        Logical::Project { input, .. } => return describe_node(plan, input, out, depth),
        Logical::Aggregate { input, .. } => return child("Aggregate", input, out, plan),
        Logical::Sort { input, .. } => return child("Sort", input, out, plan),
        Logical::Limit { input, .. } => return child("Limit", input, out, plan),
        Logical::Scan { table, .. } => scan(plan, table, None, out, depth)?,
        Logical::Filter { input, pred } => {
            let Logical::Scan { table, .. } = input.as_ref() else {
                return Err(RowError::Unsupported("EXPLAIN over derived filter".into()));
            };
            scan(plan, table, Some(pred), out, depth)?;
        }
        _ => return Err(RowError::Unsupported("EXPLAIN for this plan".into())),
    }
    Ok(())
}

fn line(depth: usize, label: &str) -> String {
    if depth == 0 {
        return label.into();
    }
    format!("{}->  {label}", " ".repeat(2 + (depth - 1) * 6))
}

fn scan(
    plan: &mut Plan<'_>,
    table: &str,
    pred: Option<&LExpr>,
    out: &mut Vec<String>,
    depth: usize,
) -> Result<(), RowError> {
    let desc = plan.require_table(table)?;
    let path = crate::index::explain(plan, &desc, pred.filter(|expr| rows::local(expr)))?;
    out.push(line(depth, &path));
    if let Some(pred) = pred {
        out.push(format!("{}Filter: {}", " ".repeat(2 + depth * 6), render(pred, &desc)?));
    }
    Ok(())
}

fn render(expr: &LExpr, desc: &TableDesc) -> Result<String, RowError> {
    Ok(match expr {
        LExpr::Column { index, .. } => desc.columns[*index].name.clone(),
        LExpr::Cmp { op, left, right } => {
            let op = if *op == CmpOp::Ne { "<>".into() } else { op.to_string() };
            format!("({} {op} {})", render(left, desc)?, render(right, desc)?)
        }
        LExpr::Or(items) | LExpr::And(items) => {
            let join = if matches!(expr, LExpr::Or(_)) { " OR " } else { " AND " };
            let parts = items.iter().map(|e| render(e, desc)).collect::<Result<Vec<_>, _>>()?;
            format!("({})", parts.join(join))
        }
        LExpr::Lit(value @ Literal::Text(_)) => format!("{value}::text"),
        LExpr::Typed {
            value: Literal::Timestamp(n),
            ty: LType::Timestamp | LType::Timestamptz,
        } => {
            let session = crate::settings::current();
            let zone = (expr.ty() == LType::Timestamptz).then_some(session.zone.as_str());
            let text =
                crate::temporal::format_timestamp_with(*n, session.style, session.order, zone)
                    .map_err(SqlError::from)?;
            format!("'{}'::{}", text, expr.ty())
        }
        LExpr::Call { function: Function::Timezone(_), args } if args.len() == 2 => {
            format!("({} AT TIME ZONE {})", render(&args[1], desc)?, render(&args[0], desc)?)
        }
        _ => expr.to_string(),
    })
}
