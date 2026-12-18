//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Every leaf and every dependent program reads through the same snapshot.

use super::{RowError, aggregate, order, region};
use crate::logical::{LExpr, Logical, SetOp};
use basisdb_mvcc::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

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
    // Identity is the lexical binding, not structural equality: distinct
    // volatile CTEs can have identical syntax but produce different values.
    common: Vec<(Arc<Logical>, Rows)>,
    members: Vec<(Arc<Logical>, HashSet<Value>)>,
}

impl<'a> Execution<'a> {
    pub(crate) fn new(planner: &'a mut crate::Planner, read: &'a mut Reader<'a>) -> Self {
        Self { planner, read, outer: Vec::new(), common: Vec::new(), members: Vec::new() }
    }

    /// Index a closed membership query by its lexical identity, once per
    /// execution. Captures and volatile calls always require evaluation.
    pub(super) fn member(
        &mut self,
        query: &Arc<Logical>,
        key: &Value,
    ) -> Result<Option<Value>, RowError> {
        if let Some((_, set)) = self.members.iter().find(|(p, _)| Arc::ptr_eq(p, query)) {
            return Ok(Some(probe(set, key)));
        }
        if !independent(query) {
            return Ok(None);
        }
        let mut set = HashSet::new();
        for mut row in self.run(query)? {
            set.insert(row.pop().ok_or_else(|| RowError::Corrupt("empty IN row".into()))?);
        }
        let result = probe(&set, key);
        self.members.push((Arc::clone(query), set));
        Ok(Some(result))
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

    /// UNION deduplicates across the entire result. Only the newly
    /// admitted rows are visible to the next evaluation of the step.
    fn recursive(
        &mut self,
        seed: &Arc<Logical>,
        step: &Logical,
        all: bool,
    ) -> Result<Rows, RowError> {
        let mut frontier = self.run(seed)?;
        let mut result = Rows::new();
        let mut seen = HashSet::new();
        let mut rounds = 0;
        loop {
            let mut fresh = Vec::new();
            for row in frontier {
                if !all
                    && !seen
                        .insert(super::numeric::key(&row, seed.columns().iter().map(|c| c.1.ty()))?)
                {
                    continue;
                }
                super::join::check_size(result.len(), row.len())?;
                result.push(row.clone());
                fresh.push(row);
            }
            if fresh.is_empty() {
                return Ok(result);
            }
            rounds += 1;
            if rounds > 65_536 {
                return Err(RowError::Limit("recursive steps"));
            }
            let mark = self.common.len();
            self.common.push((seed.clone(), fresh));
            let next = self.run(step);
            self.common.truncate(mark);
            frontier = next?;
        }
    }

    fn deliver(&mut self, plan: &Logical, prefix: Option<usize>) -> Result<Rows, RowError> {
        match plan {
            Logical::Unit => Ok(vec![Vec::new()]),
            Logical::Expand { op, args, .. } => {
                let values =
                    args.iter().map(|arg| self.eval(arg, &[])).collect::<Result<Vec<_>, _>>()?;
                op.rows(&values, prefix, |table| (self.read)(table, None))
            }
            Logical::Recursive { seed, step, all } => self.recursive(seed, step, *all),
            Logical::Common(binding) => {
                if let Some((_, rows)) = self.common.iter().find(|(p, _)| Arc::ptr_eq(p, binding)) {
                    return Ok(rows.clone());
                }
                let rows = self.run(binding)?;
                self.common.push((binding.clone(), rows.clone()));
                Ok(rows)
            }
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
            Logical::Window { input, windows } => {
                let rows = self.run(input)?;
                super::window::apply(self, windows, rows)
            }
            Logical::Aggregate { input, group, aggs } => {
                let rows = self.run(input)?;
                aggregate::run(self, group, aggs, rows)
            }
            Logical::Project { input, exprs } => {
                if let [(_, LExpr::Call { function: crate::logical::Function::Catalog(op), args })] =
                    exprs.as_slice()
                    && op.returns_set()
                {
                    let mut output = Vec::new();
                    for row in self.run(input)? {
                        let values =
                            args.iter()
                                .map(|arg| self.eval(arg, &row))
                                .collect::<Result<Vec<_>, _>>()?;
                        let remaining = prefix.map(|count| count.saturating_sub(output.len()));
                        if remaining == Some(0) {
                            break;
                        }
                        output
                            .extend(op.rows(&values, remaining, |table| (self.read)(table, None))?);
                    }
                    return Ok(output);
                }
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
pub(crate) fn local(expr: &LExpr) -> bool {
    match expr {
        LExpr::Column { .. } | LExpr::Lit(_) | LExpr::Typed { .. } => true,
        LExpr::Not(e) | LExpr::IsNull { expr: e, .. } => local(e),
        LExpr::Like { expr, pattern } => {
            pattern.as_ref().is_none_or(|p| !p.ends_with('\\')) && local(expr)
        }
        LExpr::Call { function: crate::logical::Function::IsFinite, args } => {
            args.iter().all(local)
        }
        LExpr::In(e, list) => local(e) && list.iter().all(local),
        LExpr::And(items) | LExpr::Or(items) => items.iter().all(local),
        LExpr::Cmp { left, right, .. } => local(left) && local(right),
        LExpr::Between { expr, low, high } => local(expr) && local(low) && local(high),
        _ => false,
    }
}

/// Proof by construction for projections and filters, including nested
/// membership. An outer reference anywhere in the tree invalidates reuse.
fn independent(plan: &Logical) -> bool {
    fn closed(e: &LExpr) -> bool {
        match e {
            LExpr::Member { expr, query } => closed(expr) && independent(query),
            LExpr::And(items) | LExpr::Or(items) => items.iter().all(closed),
            LExpr::Not(e) => closed(e),
            _ => local(e),
        }
    }
    match plan {
        Logical::Project { input, exprs } => {
            independent(input) && exprs.iter().all(|(_, e)| closed(e))
        }
        Logical::Filter { input, pred } => independent(input) && closed(pred),
        Logical::Scan { .. } | Logical::Unit => true,
        _ => false,
    }
}

fn probe(set: &HashSet<Value>, key: &Value) -> Value {
    if set.is_empty() {
        return Value::Bool(false);
    }
    if *key == Value::Null {
        return Value::Null;
    }
    if set.contains(key) {
        return Value::Bool(true);
    }
    if set.contains(&Value::Null) {
        return Value::Null;
    }
    Value::Bool(false)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical::{LExpr, LType};

    #[test]
    fn independent_membership_reads_one_snapshot_once() -> Result<(), RowError> {
        let column = LExpr::Column { index: 0, ty: LType::Int };
        let inner = Logical::Project {
            input: Box::new(Logical::Scan { table: "values".into(), alias: None, width: 1 }),
            exprs: vec![("n".into(), column.clone())],
        };
        let test = LExpr::Member { expr: Box::new(column), query: Arc::new(inner) };
        let mut count = 0;
        let mut read = |_: &str, _: Option<&LExpr>| {
            count += 1;
            Ok(vec![vec![Value::Int(1)], vec![Value::Null]])
        };
        let mut planner = crate::Planner::new(0);
        let mut exec = Execution::new(&mut planner, &mut read);
        assert_eq!(exec.eval(&test, &[Value::Int(1)])?, Value::Bool(true));
        assert_eq!(exec.eval(&test, &[Value::Int(2)])?, Value::Null);
        assert_eq!(exec.eval(&test, &[Value::Null])?, Value::Null);
        assert_eq!(count, 1);
        Ok(())
    }
}
