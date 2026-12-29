//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A region fixes a slot layout and all predicates before choosing a visit
//! order. Each step binds one occurrence. A hash probe only narrows the
//! candidates for an equality that must hold in every emitted row.

mod search;

use super::execute::{Execution, Row, Rows, local};
use super::{RowError, keeps};
use crate::logical::{CmpOp, JoinKind, LExpr, Literal, Logical};
use crate::planner::Planner;
use basisdb_mvcc::Value;
use search::{Input, Link, Step};
use std::collections::HashMap;
use std::ops::Range;

pub(super) fn split(node: &Logical) -> Option<(&Logical, &Logical, &LExpr)> {
    match node {
        Logical::Join { left, right, kind: JoinKind::Inner, on } if local(on) => {
            Some((left, right, on))
        }
        _ => None,
    }
}

struct Source<'a> {
    plan: &'a Logical,
    slots: Range<usize>,
}

#[derive(Default)]
struct Region<'a> {
    sources: Vec<Source<'a>>,
    predicates: Vec<LExpr>,
    width: usize,
}

impl<'a> Region<'a> {
    fn collect(&mut self, node: &'a Logical) -> Result<(), RowError> {
        if let Some((left, right, on)) = split(node) {
            let base = self.width;
            self.collect(left)?;
            self.collect(right)?;
            self.constrain(on, base)?;
        } else {
            let start = self.width;
            self.width += node.width();
            self.sources.push(Source { plan: node, slots: start..self.width });
        }
        Ok(())
    }

    fn constrain(&mut self, expr: &LExpr, base: usize) -> Result<(), RowError> {
        match expr {
            LExpr::And(items) => {
                for e in items {
                    self.constrain(e, base)?;
                }
            }
            LExpr::Lit(Literal::Bool(true)) => {}
            _ => self.predicates.push(
                remap(expr.clone(), &|i| base.checked_add(i))
                    .map_err(|()| RowError::Corrupt("join slot overflow".into()))?,
            ),
        }
        Ok(())
    }

    fn load(&self, exec: &mut Execution<'_>) -> Result<Vec<Rows>, RowError> {
        let mut data = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let source_rows = match source.plan {
                Logical::Scan { table, .. } => {
                    // A whole conjunct may be executed at its scan only when
                    // every referenced slot belongs to that occurrence.
                    let parts: Vec<_> = self
                        .predicates
                        .iter()
                        .filter_map(|expr| {
                            remap(expr.clone(), &|i| {
                                source.slots.contains(&i).then(|| i - source.slots.start)
                            })
                            .ok()
                        })
                        .collect();
                    if parts.is_empty() {
                        (exec.read)(table, None)?
                    } else {
                        let pred = LExpr::And(parts);
                        let mut kept = Rows::new();
                        for row in (exec.read)(table, Some(&pred))? {
                            if keeps(&pred, &row)? {
                                kept.push(row);
                            }
                        }
                        kept
                    }
                }
                other => exec.run(other)?,
            };
            data.push(source_rows);
        }
        Ok(data)
    }

    fn estimates(&self, data: &[Rows]) -> Vec<Input> {
        let mut inputs: Vec<_> =
            data.iter().map(|rows| Input { rows: rows.len(), links: Vec::new() }).collect();
        let owner = |slot| self.sources.partition_point(|s| s.slots.end <= slot);
        for expr in &self.predicates {
            let LExpr::Cmp { op: CmpOp::Eq, left, right } = expr else { continue };
            let (LExpr::Column { index: a, .. }, LExpr::Column { index: b, .. }) =
                (&**left, &**right)
            else {
                continue;
            };
            if !super::numeric::binary_equality(left.ty(), right.ty()) {
                continue;
            }
            for (&this, &slot) in [(a, b), (b, a)] {
                let input = owner(this);
                let parent = owner(slot);
                if input == parent {
                    continue;
                }
                let local = this - self.sources[input].slots.start;
                let mut frequencies = HashMap::new();
                for row in &data[input] {
                    if row[local] != Value::Null {
                        *frequencies.entry(&row[local]).or_insert(0usize) += 1;
                    }
                }
                let fanout = frequencies.into_values().max().unwrap_or(0);
                inputs[input].links.push(Link { parent, slot, local, fanout });
            }
        }
        inputs
    }
}

fn remap(expr: LExpr, slot: &impl Fn(usize) -> Option<usize>) -> Result<LExpr, ()> {
    match expr {
        LExpr::Column { index, ty } => Ok(LExpr::Column { index: slot(index).ok_or(())?, ty }),
        other => other.try_map_children(|e| remap(e, slot)),
    }
}

struct Probe<'a> {
    input: usize,
    slots: Range<usize>,
    rows: &'a Rows,
    buckets: Option<(usize, HashMap<&'a Value, Vec<usize>>)>,
}

impl<'a> Probe<'a> {
    fn build(step: Step, source: &Source<'_>, rows: &'a Rows) -> Self {
        let buckets = step.key.map(|key| {
            let mut map = HashMap::new();
            for (i, row) in rows.iter().enumerate() {
                let value = &row[key.local];
                if value != &Value::Null {
                    map.entry(value).or_insert_with(Vec::new).push(i);
                }
            }
            (key.slot, map)
        });
        Self { input: step.input, slots: source.slots.clone(), rows, buckets }
    }
}

struct Cursor<'a> {
    row: Row,
    positions: Vec<usize>,
    predicates: &'a [LExpr],
    output: Vec<(Vec<usize>, Row)>,
    planner: &'a mut Planner,
}

impl Cursor<'_> {
    fn extend(&mut self, steps: &[Probe<'_>]) -> Result<(), RowError> {
        let Some((step, tail)) = steps.split_first() else {
            for e in self.predicates {
                if !keeps(e, &self.row)? {
                    return Ok(());
                }
            }
            super::join::check_size(self.output.len(), self.row.len())?;
            self.output.push((self.positions.clone(), self.row.clone()));
            return Ok(());
        };
        let hits = step
            .buckets
            .as_ref()
            .map(|(slot, map)| map.get(&self.row[*slot]).map_or(&[][..], Vec::as_slice));
        let mut visit = |i: usize| {
            self.planner.visit();
            self.positions[step.input] = i;
            self.row[step.slots.clone()].clone_from_slice(&step.rows[i]);
            self.extend(tail)
        };
        match hits {
            Some(hits) => {
                for &i in hits {
                    visit(i)?;
                }
            }
            None => {
                for i in 0..step.rows.len() {
                    visit(i)?;
                }
            }
        }
        Ok(())
    }
}

fn product(left: &Rows, right: &Rows) -> Result<Rows, RowError> {
    let (Some(a), Some(b)) = (left.first(), right.first()) else { return Ok(Vec::new()) };
    let count = left.len().saturating_mul(right.len());
    super::join::check_size(count - 1, a.len() + b.len())?;
    let mut result = Vec::with_capacity(count);
    let swap = left.len() < right.len();
    let (outer, inner) = if swap { (right, left) } else { (left, right) };
    for first in outer {
        for second in inner {
            let (a, b) = if swap { (second, first) } else { (first, second) };
            result.push(a.iter().chain(b).cloned().collect());
        }
    }
    Ok(result)
}

impl Execution<'_> {
    pub(super) fn region(
        &mut self,
        plan: &Logical,
        filter: Option<&LExpr>,
    ) -> Result<Rows, RowError> {
        let mut region = Region::default();
        region.collect(plan)?;
        if let Some(filter) = filter {
            region.constrain(filter, 0)?;
        }
        let data = region.load(self)?;
        // Two independently filtered scans form a Cartesian product.
        // Reuse the smaller input in the inner loop; neither a hash table
        // nor a per-pair predicate or a sort is necessary.
        if let [a, b] = data.as_slice()
            && region.sources.iter().all(|s| matches!(s.plan, Logical::Scan { .. }))
            && region.predicates.iter().all(|p| {
                region
                    .sources
                    .iter()
                    .any(|s| remap(p.clone(), &|i| s.slots.contains(&i).then_some(i)).is_ok())
            })
        {
            return product(a, b);
        }
        let inputs = region.estimates(&data);
        region.execute(&data, &inputs, self.planner)
    }
}

impl Region<'_> {
    fn execute(
        &self,
        data: &[Rows],
        inputs: &[Input],
        planner: &mut Planner,
    ) -> Result<Rows, RowError> {
        let order = search::choose(planner, inputs);
        let steps: Vec<_> = order
            .into_iter()
            .map(|s| Probe::build(s, &self.sources[s.input], &data[s.input]))
            .collect();
        let mut cursor = Cursor {
            row: vec![Value::Null; self.width],
            positions: vec![0; inputs.len()],
            predicates: &self.predicates,
            output: Vec::new(),
            planner,
        };
        cursor.extend(&steps)?;
        // Restore the source's enumeration for LIMIT, ties and downstream errors.
        cursor.output.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(cursor.output.into_iter().map(|(_, row)| row).collect())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::logical::Command;

    /// A cost estimate never certifies emptiness or supplies an equality key.
    #[test]
    fn preserve_duplicates_with_arbitrary_estimates() {
        let sql = "SELECT * FROM (VALUES (1,1),(1,2),(NULL,3)) a(k,x)
                 JOIN (VALUES (1,20),(1,10),(NULL,0)) b(k,y) ON a.k=b.k
                 JOIN (VALUES (10),(20),(20)) c(y) ON c.y=b.y";
        let stmt = crate::parse(sql).expect("parse");
        let Command::Query(Logical::Project { input, .. }) =
            crate::bind(&stmt[0], &|_| None).expect("bind")
        else {
            panic!("expected join projection");
        };
        let mut region = Region::default();
        region.collect(&input).expect("pure joins");
        let mut planner = Planner::new(0);
        let data = region
            .load(&mut Execution::new(&mut planner, &mut |_, _| panic!("no scans")))
            .expect("values");
        let expected: Rows = [1, 2]
            .into_iter()
            .flat_map(|x| {
                [20, 20, 10].map(move |y| [1, x, 1, y, y].into_iter().map(Value::Int).collect())
            })
            .collect();
        for estimates in [[0, 0, 0], [0, 1, usize::MAX], [usize::MAX, 3, 0], [10, 0, 9]] {
            let mut inputs = region.estimates(&data);
            for (i, input) in inputs.iter_mut().enumerate() {
                input.rows = estimates[i];
                for key in &mut input.links {
                    key.fanout = estimates[key.parent];
                }
            }
            for budget in 0..=24 {
                let mut planner = Planner::new(budget);
                assert_eq!(region.execute(&data, &inputs, &mut planner).expect("join"), expected);
                assert!(planner.explored() <= budget);
            }
        }
    }
}
