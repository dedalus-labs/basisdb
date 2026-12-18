//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Every leaf and every dependent program reads through the same snapshot.

use super::{RowError, aggregate, order, region};
use crate::logical::{LExpr, Logical, SetOp};
use basisdb_mvcc::Value;
use std::collections::{HashMap, HashSet};

pub(super) type Row = Vec<Value>;
pub(super) type Rows = Vec<Row>;
type Reader<'a> = dyn FnMut(&str, Option<&LExpr>) -> Result<Rows, RowError> + 'a;

/// Runs `plan` over `rows`, the scanned table's rows in key order.
pub fn run(plan: &Logical, rows: Vec<Vec<Value>>) -> Result<Vec<Vec<Value>>, RowError> {
    let mut input = Some(rows);
    Execution::new(&mut crate::Planner::new(0), &mut |_, _| {
        input.take().ok_or_else(|| RowError::Unsupported("more than one preloaded scan".into()))
    })
    .run(plan)
}

pub(crate) struct Execution<'a> {
    pub(super) read: &'a mut Reader<'a>,
    pub(super) planner: &'a mut crate::Planner,
    pub(super) outer: Vec<Row>,
}

impl<'a> Execution<'a> {
    pub(crate) fn new(planner: &'a mut crate::Planner, read: &'a mut Reader<'a>) -> Self {
        Self { planner, read, outer: Vec::new() }
    }

    pub(super) fn nested(&mut self, query: &Logical, row: &[Value]) -> Result<Rows, RowError> {
        self.outer.push(row.to_vec());
        let result = self.run(query);
        self.outer.pop();
        result
    }

    pub(crate) fn run(&mut self, plan: &Logical) -> Result<Rows, RowError> {
        self.deliver(plan, None)
    }

    fn deliver(&mut self, plan: &Logical, prefix: Option<usize>) -> Result<Rows, RowError> {
        match plan {
            Logical::Unit => Ok(vec![Vec::new()]),
            Logical::Scan { table, .. } => (self.read)(table, None),
            Logical::Values { rows, .. } => {
                rows.iter().map(|r| r.iter().map(|e| self.eval(e, &[])).collect()).collect()
            }
            Logical::Set { left, right, op, all, columns } => {
                let left = self.run(left)?;
                let right = self.run(right)?;
                combine(left, right, *op, *all, columns)
            }
            node if region::split(node).is_some() => self.region(node, None),
            Logical::Join { left, right, kind, on } => self.join(left, right, *kind, on),
            Logical::Filter { input, pred } => {
                if region::split(input).is_some() && local(pred) {
                    return self.region(input, Some(pred));
                }
                let rows = match input.as_ref() {
                    Logical::Scan { table, .. } if local(pred) => (self.read)(table, Some(pred))?,
                    other => self.run(other)?,
                };
                let mut kept = Vec::new();
                for row in rows {
                    if self.eval(pred, &row)? == Value::Bool(true) {
                        kept.push(row);
                    }
                }
                Ok(kept)
            }
            Logical::Aggregate { input, group, aggs } => {
                let rows = self.run(input)?;
                aggregate::run(self, group, aggs, rows)
            }
            Logical::Project { input, exprs } => {
                // Removing hidden sort slots preserves order and cannot raise an error.
                let demand =
                    prefix.filter(|_| exprs.iter().all(|(_, e)| matches!(e, LExpr::Column { .. })));
                self.deliver(input, demand)?
                    .iter()
                    .map(|row| exprs.iter().map(|(_, expr)| self.eval(expr, row)).collect())
                    .collect()
            }
            Logical::Sort { input, keys } => {
                let rows = self.run(input)?;
                order::sort(rows, keys, input.columns(), prefix, self.planner)
            }
            Logical::Limit { input, limit, offset } => {
                let offset = usize::try_from(*offset).unwrap_or(usize::MAX);
                let n = limit.and_then(|n| usize::try_from(n).ok());
                let prefix = n.and_then(|count| count.checked_add(offset));
                let rows = self.deliver(input, prefix)?.into_iter().skip(offset);
                Ok(rows.take(n.unwrap_or(usize::MAX)).collect())
            }
        }
    }
}

// An index cannot skip the evaluation of a fallible or dependent expression.
pub(super) fn local(expr: &LExpr) -> bool {
    match expr {
        LExpr::Column { .. } | LExpr::Lit(_) => true,
        LExpr::Not(e)
        | LExpr::IsNull { expr: e, .. }
        | LExpr::In(e, _)
        | LExpr::Like { expr: e, .. } => local(e),
        LExpr::And(items) | LExpr::Or(items) => items.iter().all(local),
        LExpr::Cmp { left, right, .. } => local(left) && local(right),
        LExpr::Between { expr, low, high } => local(expr) && local(low) && local(high),
        _ => false,
    }
}

fn combine(
    mut left: Rows,
    right: Rows,
    op: SetOp,
    all: bool,
    columns: &[(String, LExpr)],
) -> Result<Rows, RowError> {
    let key = |row: &Row| super::numeric::key(row, columns.iter().map(|(_, e)| e.ty()));
    let mut remaining = HashMap::new();
    if op == SetOp::Union {
        left.extend(right);
        if all {
            return Ok(left);
        }
    } else {
        for row in right {
            *remaining.entry(key(&row)?).or_insert(0usize) += 1;
        }
    }
    let mut seen = HashSet::new();
    let mut out = Rows::new();
    for row in left {
        let id = key(&row)?;
        if op != SetOp::Union {
            let present = remaining.get_mut(&id).is_some_and(|n| {
                if *n == 0 {
                    return false;
                }
                if all {
                    *n -= 1;
                }
                true
            });
            if present != (op == SetOp::Intersect) {
                continue;
            }
        }
        if all || seen.insert(id) {
            out.push(row);
        }
    }
    Ok(out)
}
