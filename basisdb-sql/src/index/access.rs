//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Extract necessary conditions. A probe names a point or a contiguous span
//! in an ordered keyspace. It can narrow candidate rows but never decides
//! whether the row passes SQL's three-valued predicate.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included};

use basisdb_mvcc::txn::{prefix_end, prefix_range};
use basisdb_mvcc::{KeyRange, KeyValue, Value};

use super::{Index, Indexes};
use crate::catalog::TableDesc;
use crate::kv::keys;
use crate::logical::{CmpOp, LExpr, LType, Literal};
use crate::rows::{RowError, to_value};
use crate::write::Plan;

// The fan-out budget bounds planning work independently of write admission.
const MAX_PROBES: usize = 1000;

#[derive(Default)]
struct Terms {
    // A branch under OR contributes only if all alternatives constrain
    // the same column. Keep a single set per column to bound fan-out.
    equal: BTreeMap<usize, BTreeSet<Value>>,
    bounds: BTreeMap<usize, Vec<(CmpOp, Value)>>,
}

fn literal(expr: &LExpr, column: LType) -> Option<&Literal> {
    // Comparison promotes an integer to float, but its index key never
    // changes representation. Such a predicate cannot select a raw key.
    // A cross-calendar comparison may also depend on the session zone,
    // and a date counts days where a timestamp counts microseconds.
    if column.is_float() != expr.ty().is_float()
        || (column.is_calendar() && column.base() != expr.ty().base())
    {
        return None;
    }

    match expr {
        // NUMERIC is carried as text. Its bytes would probe a different
        // keyspace than an integer column compared at decimal precision.
        LExpr::Lit(v) | LExpr::Typed { value: v, .. } if !matches!(v, Literal::Decimal(_)) => {
            Some(v)
        }
        _ => None,
    }
}

fn equality(pred: &LExpr) -> Option<(usize, BTreeSet<Value>)> {
    match pred {
        LExpr::Cmp { op: CmpOp::Eq, left, right } => match (&**left, &**right) {
            (LExpr::Column { index, ty }, v) | (v, LExpr::Column { index, ty }) => {
                Some((*index, BTreeSet::from([to_value(literal(v, *ty)?)])))
            }
            _ => None,
        },
        LExpr::In(expr, list) => {
            let LExpr::Column { index, ty } = **expr else {
                return None;
            };
            let mut values = BTreeSet::new();
            for item in list {
                let v = literal(item, ty)?;
                if !matches!(v, Literal::Null) {
                    values.insert(to_value(v));
                }
            }
            Some((index, values))
        }
        LExpr::IsNull { expr, negated: false } => {
            let LExpr::Column { index, .. } = **expr else {
                return None;
            };
            Some((index, BTreeSet::from([Value::Null])))
        }
        LExpr::Or(items) => {
            let (first, rest) = items.split_first()?;
            let (index, mut values) = equality(first)?;
            for item in rest {
                let (other, more) = equality(item)?;
                if other != index {
                    return None;
                }
                values.extend(more);
            }
            Some((index, values))
        }
        _ => None,
    }
}

fn reverse(op: CmpOp) -> CmpOp {
    match op {
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::Le => CmpOp::Ge,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::Ge => CmpOp::Le,
        CmpOp::Eq | CmpOp::Ne => op,
    }
}

impl Terms {
    fn gather(&mut self, pred: &LExpr) {
        if let Some((column, mut values)) = equality(pred) {
            if let Some(previous) = self.equal.get(&column) {
                // SQL interval equality can equate different raw triples.
                // Keep a necessary condition and let the residual compare.
                if values.iter().any(|v| matches!(v, Value::Bytes(_))) {
                    return;
                }
                values.retain(|v| previous.contains(v));
            }
            self.equal.insert(column, values);
            return;
        }
        match pred {
            LExpr::And(items) => {
                for item in items {
                    self.gather(item);
                }
            }
            LExpr::Cmp { op, left, right } => match (&**left, &**right) {
                (LExpr::Column { index, ty }, value) => self.bound(*index, *ty, *op, value),
                (value, LExpr::Column { index, ty }) => {
                    self.bound(*index, *ty, reverse(*op), value);
                }
                _ => {}
            },
            LExpr::Between { expr, low, high } => {
                if let LExpr::Column { index, ty } = **expr {
                    self.bound(index, ty, CmpOp::Ge, low);
                    self.bound(index, ty, CmpOp::Le, high);
                }
            }
            _ => {}
        }
    }

    fn bound(&mut self, index: usize, ty: LType, op: CmpOp, expr: &LExpr) {
        let Some(v) = literal(expr, ty) else { return };
        if !matches!(op, CmpOp::Ne | CmpOp::Eq) && !matches!(v, Literal::Null) {
            self.bounds.entry(index).or_default().push((op, to_value(v)));
        }
    }
}

/// A B-tree seek consists of zero or more fixed components, then at most
/// one range. Fully bound, non-null unique keys need just a Get.
struct Seek<'a> {
    index: Option<&'a Index>,
    prefix: &'a [usize],
    range: Option<usize>,
    point: bool,
}
impl<'a> Seek<'a> {
    fn new(index: Option<&'a Index>, columns: &'a [usize], terms: &Terms) -> Self {
        let mut count = 0;
        let mut probes = 1usize;
        let mut non_null = true;
        for column in columns {
            let Some(values) = terms.equal.get(column) else {
                break;
            };
            probes = probes.saturating_mul(values.len());
            // A large Cartesian product isn't selective. Stop at the
            // preceding prefix and leave the rest to the residual filter.
            if probes > MAX_PROBES {
                break;
            }
            non_null &= !values.contains(&Value::Null);
            count += 1;
        }
        let range = columns
            .get(count)
            .copied()
            .filter(|i| !index.is_some_and(|ix| ix.hashed) && terms.bounds.contains_key(i));
        let point = non_null
            && count > 0
            && count == columns.len()
            && index.is_none_or(|ix| ix.kind.is_unique());
        Self { index, prefix: &columns[..count], range, point }
    }

    /// Prefer exact lookups, then the longest constrained prefix, with
    /// the primary key winning ties to avoid an extra row lookup.
    fn rank(&self) -> (bool, usize, bool, bool) {
        (self.point, self.prefix.len(), self.range.is_some(), self.index.is_none())
    }

    fn probes(&self, desc: &TableDesc, terms: &Terms) -> Result<Vec<KeyRange>, RowError> {
        let root = match self.index {
            None => keys::row_prefix(&desc.name, [])?,
            Some(ix) => ix.prefix(),
        };
        let mut prefixes = vec![root];
        for (position, col) in self.prefix.iter().enumerate() {
            let values = &terms.equal[col];
            let mut next = Vec::with_capacity(prefixes.len() * values.len());
            for prefix in prefixes {
                for v in values {
                    let mut key = prefix.clone();
                    match self.index {
                        Some(index) => index.append(&mut key, v, index.descending[position])?,
                        None => keys::append_ordered(&mut key, v, false)?,
                    }
                    next.push(key);
                }
            }
            if values.iter().any(|v| matches!(v, Value::Bytes(_))) {
                next.sort_unstable();
                next.dedup();
            }
            prefixes = next;
        }
        let timestamps = self
            .range
            .filter(|&i| matches!(desc.columns[i].ty.base(), LType::Timestamp | LType::Timestamptz))
            .map(|i| timestamp_bounds(&terms.bounds[&i]))
            .transpose()?;
        let mut spans = Vec::with_capacity(prefixes.len());
        for prefix in prefixes {
            if self.point {
                spans.push(keys::single(prefix));
            } else if let Some(column) = self.range {
                let descending = self.index.is_some_and(|ix| ix.descending[self.prefix.len()]);
                let Some(bounds) = &timestamps else {
                    spans.extend(bounded_span(&prefix, &terms.bounds[&column], descending)?);
                    continue;
                };
                for range in bounds {
                    spans.extend(bounded_span(&prefix, range, descending)?);
                }
            } else {
                spans.push(prefix_range(prefix));
            }
        }
        Ok(spans)
    }
}

/// Intersect predicates on the logical axis before seeking in storage order.
/// An exclusive bound past either infinity describes the empty set.
fn timestamp_bounds(bounds: &[(CmpOp, Value)]) -> Result<Vec<[(CmpOp, Value); 2]>, RowError> {
    let (mut low, mut high) = (i128::MIN, i128::MAX);
    for (op, value) in bounds {
        let Value::Int(raw) = value else {
            return Err(RowError::Corrupt("invalid timestamp bound".into()));
        };
        let t = crate::temporal::timestamp_key(*raw);
        match op {
            CmpOp::Gt if t == i128::MAX => return Ok(Vec::new()),
            CmpOp::Lt if t == i128::MIN => return Ok(Vec::new()),
            CmpOp::Ge | CmpOp::Gt => low = low.max(t + i128::from(*op == CmpOp::Gt)),
            CmpOp::Le | CmpOp::Lt => high = high.min(t - i128::from(*op == CmpOp::Lt)),
            _ => return Err(RowError::Corrupt("invalid timestamp inequality".into())),
        }
    }
    Ok(crate::temporal::epoch::storage_ranges(low, high)
        .map(|(lo, hi)| [(CmpOp::Ge, Value::Int(lo)), (CmpOp::Le, Value::Int(hi))])
        .collect())
}

fn bounded_span(
    prefix: &[u8],
    bounds: &[(CmpOp, Value)],
    descending: bool,
) -> Result<Option<KeyRange>, RowError> {
    // The open interval between the two null sentinels holds every non-null key.
    let mut lo = prefix.to_vec();
    lo.push(1);
    let mut hi = prefix.to_vec();
    hi.push(0xff);
    for (op, value) in bounds {
        let mut key = prefix.to_vec();
        let op = if descending { reverse(*op) } else { *op };
        keys::append_ordered(&mut key, value, descending)?;
        // All suffixes of a component belong on the same side.
        if matches!(op, CmpOp::Gt | CmpOp::Le) {
            key =
                prefix_end(&key).ok_or_else(|| RowError::Corrupt("unbounded SQL prefix".into()))?;
        }
        if matches!(op, CmpOp::Ge | CmpOp::Gt) {
            lo = lo.max(key);
        } else {
            hi = hi.min(key);
        }
    }
    Ok((lo < hi).then_some((Included(lo), Excluded(hi))))
}

/// A row-valued IN is an OR of conjunctions. Only union complete keys.
/// Splitting the columns into independent lists would multiply probes and
/// read combinations that never appeared together.
fn tuple_keys(
    desc: &TableDesc,
    pred: &LExpr,
    common: &Terms,
) -> Result<Option<BTreeSet<Vec<u8>>>, RowError> {
    fn alternatives(pred: &LExpr) -> Option<&[LExpr]> {
        match pred {
            LExpr::Or(items) => Some(items),
            LExpr::And(items) => items.iter().find_map(alternatives),
            _ => None,
        }
    }
    let Some(items) = alternatives(pred) else {
        return Ok(None);
    };
    if desc.primary_key.is_empty() || items.len() > MAX_PROBES {
        return Ok(None);
    }
    let mut keys = BTreeSet::new();
    for item in items {
        let mut terms = Terms::default();
        terms.gather(item);
        let mut key = keys::row_prefix(&desc.name, [])?;
        for column in &desc.primary_key {
            let Some(values) = terms.equal.get(column).or_else(|| common.equal.get(column)) else {
                return Ok(None);
            };
            let mut values = values.iter();
            let (Some(val), None) = (values.next(), values.next()) else {
                return Ok(None);
            };
            if *val == Value::Null {
                return Ok(None);
            }
            keys::append_key(&mut key, val)?;
        }
        keys.insert(key);
    }
    Ok(Some(keys))
}

/// One access decision serves both execution and EXPLAIN. The choice only
/// requires descriptors; no candidate row is read until execution.
enum Access<'a> {
    Empty,
    Heap,
    Probe { index: Option<&'a Index>, ranges: Vec<KeyRange> },
}

fn choose<'a>(
    plan: &mut Plan<'_>,
    desc: &'a TableDesc,
    filter: Option<&LExpr>,
    indexes: Option<&'a Indexes>,
    loaded: &'a mut Option<Indexes>,
) -> Result<Access<'a>, RowError> {
    let Some(filter) = filter else { return Ok(Access::Heap) };
    let mut terms = Terms::default();
    terms.gather(filter);
    if let Some(points) = tuple_keys(desc, filter, &terms)? {
        return Ok(Access::Probe {
            index: None,
            ranges: points.into_iter().map(keys::single).collect(),
        });
    }
    if terms.equal.is_empty() && terms.bounds.is_empty() {
        return Ok(Access::Heap);
    }
    if terms.equal.values().any(BTreeSet::is_empty) {
        return Ok(Access::Empty);
    }
    let mut best = Seek::new(None, &desc.primary_key, &terms);
    if !best.point {
        let indexes = if let Some(existing) = indexes {
            existing
        } else {
            loaded.insert(super::load(plan, desc)?)
        };
        for ix in &indexes.0 {
            if let Some((column, required)) = &ix.filter
                && !terms
                    .equal
                    .get(column)
                    .is_some_and(|set| set.len() == 1 && set.contains(required))
            {
                continue;
            }
            let path = Seek::new(Some(ix), &ix.columns, &terms);
            if path.rank() > best.rank() {
                best = path;
            }
        }
    }
    if best.prefix.is_empty() && best.range.is_none() {
        return Ok(Access::Heap);
    }
    let ranges = best.probes(desc, &terms)?;
    // A secondary point lookup reads the index entry and its owner.
    // Compare their combined cost to one pass over a small relation.
    if best.point
        && ranges.len() > 1
        && crate::settings::current().seqscan
        && let Some(size) = best.index.and_then(|i| i.build_rows)
        && size > 0
        && ranges.len().saturating_mul(2) >= size
    {
        return Ok(Access::Heap);
    }
    Ok(Access::Probe { index: best.index, ranges })
}

pub(crate) fn explain(
    plan: &mut Plan<'_>,
    desc: &TableDesc,
    filter: Option<&LExpr>,
) -> Result<String, RowError> {
    let table = &desc.name;
    Ok(match choose(plan, desc, filter, None, &mut None)? {
        Access::Empty => "Empty Result".into(),
        Access::Heap => format!("Seq Scan on {table}"),
        Access::Probe { index: None, .. } => format!("Primary Key Scan on {table}"),
        Access::Probe { index: Some(ix), .. } => format!("Index Scan using {} on {table}", ix.name),
    })
}

pub(crate) fn candidates(
    plan: &mut Plan<'_>,
    desc: &TableDesc,
    filter: Option<&LExpr>,
    indexes: Option<&Indexes>,
) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
    let decode = |kv: KeyValue| {
        let values = keys::decode_row(desc, &kv.record.value)?;
        Ok((kv, values))
    };
    let mut loaded = None;
    let (ranges, index) = match choose(plan, desc, filter, indexes, &mut loaded)? {
        Access::Empty => return Ok(Vec::new()),
        Access::Heap => {
            return plan.scan(keys::rows(&desc.name))?.into_iter().map(decode).collect();
        }
        Access::Probe { index, ranges } => (ranges, index),
    };
    let mut found = Vec::new();
    for range in ranges {
        if let (Included(key), Included(_)) = range {
            found.extend(plan.get(key)?);
        } else {
            found.extend(plan.scan(range)?);
        }
    }
    match index {
        None => found.into_iter().map(decode).collect(),
        Some(ix) => ix.fetch(plan, desc, found),
    }
}

impl Index {
    // Resolve each candidate against the very same snapshot as its index entry.
    fn fetch(
        &self,
        plan: &mut Plan<'_>,
        desc: &TableDesc,
        found: Vec<KeyValue>,
    ) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
        let mut rows = Vec::with_capacity(found.len());
        for item in found {
            // Range compares find insertions. Pin index entries and base
            // rows too, including concurrent removals and non-key changes.
            plan.observe(&item);
            let key = self.owner_key(desc, &item)?;
            let base = plan
                .get(key)?
                .ok_or_else(|| RowError::Corrupt(format!("dangling entry in {}", self.name)))?;
            let values = keys::decode_row(desc, &base.record.value)?;
            if !self
                .entry(&base.key, Some(&values))?
                .is_some_and(|(k, v)| k == item.key && v == item.record.value)
            {
                return Err(RowError::Corrupt(format!("misowned entry in {}", self.name)));
            }
            rows.push((base, values));
        }
        // Preserve the deterministic primary-key order of unordered scans,
        // including for DML that will modify the chosen index.
        rows.sort_unstable_by(|a, b| a.0.key.cmp(&b.0.key));
        Ok(rows)
    }
}
