//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Extract necessary conditions. A probe names a point or a contiguous span
//! in an ordered keyspace. It can narrow candidate rows but never decides
//! whether the row passes SQL's three-valued predicate.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included};
use std::ops::RangeBounds;

use basisdb_mvcc::txn::{prefix_end, prefix_range};
use basisdb_mvcc::{KeyRange, KeyValue, Value};

use super::{Index, Indexes};
use crate::catalog::TableDesc;
use crate::kv::keys;
use crate::logical::{CmpOp, LExpr, Literal};
use crate::rows::{RowError, to_value};
use crate::write::{MAX_STATEMENT_ROWS, Plan};

#[derive(Default)]
struct Terms {
    // A branch under OR contributes only if all alternatives constrain
    // the same column. Keep a single set per column to bound fan-out.
    equal: BTreeMap<usize, BTreeSet<Value>>,
    bounds: BTreeMap<usize, Vec<(CmpOp, Value)>>,
}

fn equality(pred: &LExpr) -> Option<(usize, BTreeSet<Value>)> {
    match pred {
        LExpr::Cmp { op: CmpOp::Eq, left, right } => match (&**left, &**right) {
            (LExpr::Column { index, .. }, LExpr::Lit(v))
            | (LExpr::Lit(v), LExpr::Column { index, .. }) => {
                Some((*index, BTreeSet::from([to_value(v)])))
            }
            _ => None,
        },
        LExpr::In(expr, list) => {
            let LExpr::Column { index, .. } = **expr else {
                return None;
            };
            Some((
                index,
                list.iter().filter(|v| !matches!(v, Literal::Null)).map(to_value).collect(),
            ))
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
                (LExpr::Column { index, .. }, LExpr::Lit(value)) => self.bound(*index, *op, value),
                (LExpr::Lit(value), LExpr::Column { index, .. }) => {
                    self.bound(*index, reverse(*op), value);
                }
                _ => {}
            },
            LExpr::Between { expr, low, high } => {
                if let LExpr::Column { index, .. } = **expr {
                    if let LExpr::Lit(v) = &**low {
                        self.bound(index, CmpOp::Ge, v);
                    }
                    if let LExpr::Lit(v) = &**high {
                        self.bound(index, CmpOp::Le, v);
                    }
                }
            }
            _ => {}
        }
    }

    fn bound(&mut self, index: usize, op: CmpOp, v: &Literal) {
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
            if probes > MAX_STATEMENT_ROWS {
                break;
            }
            non_null &= !values.contains(&Value::Null);
            count += 1;
        }
        let range = columns.get(count).copied().filter(|i| terms.bounds.contains_key(i));
        let point =
            non_null && count > 0 && count == columns.len() && index.is_none_or(|ix| ix.unique);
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
                    keys::append_ordered(
                        &mut key,
                        v,
                        self.index.is_some_and(|ix| ix.descending[position]),
                    )?;
                    next.push(key);
                }
            }
            prefixes = next;
        }
        let mut spans = Vec::with_capacity(prefixes.len());
        for prefix in prefixes {
            if self.point {
                spans.push(keys::single(prefix));
            } else if let Some(column) = self.range {
                let desc = self.index.is_some_and(|ix| ix.descending[self.prefix.len()]);
                // The open interval between the two null sentinels holds every non-null key.
                let mut lo = prefix.clone();
                lo.push(1);
                let mut hi = prefix.clone();
                hi.push(0xff);
                for (op, v) in &terms.bounds[&column] {
                    let mut key = prefix.clone();
                    let op = if desc { reverse(*op) } else { *op };
                    keys::append_ordered(&mut key, v, desc)?;
                    // All suffixes of a component belong on the same side.
                    if matches!(op, CmpOp::Gt | CmpOp::Le) {
                        key = prefix_end(&key)
                            .ok_or_else(|| RowError::Corrupt("unbounded SQL prefix".into()))?;
                    }
                    if matches!(op, CmpOp::Ge | CmpOp::Gt) {
                        lo = lo.max(key);
                    } else {
                        hi = hi.min(key);
                    }
                }
                if lo < hi {
                    spans.push((Included(lo), Excluded(hi)));
                }
            } else {
                spans.push(prefix_range(prefix));
            }
        }
        Ok(spans)
    }
}

/// Read the row address without duplicating the primary key on disk. For
/// nonunique indexes the index columns and disambiguating suffix, together,
/// contain every component of the primary key.
impl Index {
    fn owner_key(&self, desc: &TableDesc, entry: &KeyValue) -> Result<Vec<u8>, RowError> {
        let invalid = || RowError::Corrupt(format!("invalid row pointer in index {}", self.name));
        let root = self.prefix();
        let mut data = entry.key.strip_prefix(root.as_slice()).ok_or_else(invalid)?;
        let mut parts = vec![std::borrow::Cow::Borrowed(&[][..]); desc.columns.len()];
        let mut unique = self.unique;
        for (&i, &desc) in self.columns.iter().zip(&self.descending) {
            parts[i] = keys::take_component(&mut data, desc)?;
            unique &= parts[i].as_ref() != [0xff];
        }
        let key = if unique {
            let Value::Bytes(owner) = &entry.record.value else {
                return Err(invalid());
            };
            if !data.is_empty() {
                return Err(invalid());
            }
            owner.clone()
        } else {
            if entry.record.value != Value::Null {
                return Err(invalid());
            }
            if self.hidden {
                data.to_vec()
            } else {
                for &i in &self.suffix {
                    parts[i] = keys::take_component(&mut data, false)?;
                }
                if !data.is_empty() {
                    return Err(invalid());
                }
                let mut key = keys::row_prefix(&desc.name, [])?;
                for &i in &desc.primary_key {
                    key.extend_from_slice(&parts[i]);
                }
                key
            }
        };
        if !keys::rows(&desc.name).contains(&key) {
            return Err(invalid());
        }
        Ok(key)
    }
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
    if desc.primary_key.is_empty() || items.len() > MAX_STATEMENT_ROWS {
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
    let Some(filter) = filter else {
        return plan.scan(keys::rows(&desc.name))?.into_iter().map(decode).collect();
    };
    let mut terms = Terms::default();
    terms.gather(filter);
    if let Some(points) = tuple_keys(desc, filter, &terms)? {
        return points
            .into_iter()
            .filter_map(|key| plan.get(key).transpose())
            .map(|kv| decode(kv?))
            .collect();
    }
    if terms.equal.is_empty() && terms.bounds.is_empty() {
        return plan.scan(keys::rows(&desc.name))?.into_iter().map(decode).collect();
    }
    if terms.equal.values().any(BTreeSet::is_empty) {
        return Ok(Vec::new());
    }
    let mut best = Seek::new(None, &desc.primary_key, &terms);
    let loaded;
    if !best.point {
        let indexes = if let Some(existing) = indexes {
            existing
        } else {
            loaded = super::load(plan, desc)?;
            &loaded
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
    let mut found = Vec::new();
    for range in best.probes(desc, &terms)? {
        if let (Included(key), Included(_)) = range {
            found.extend(plan.get(key)?);
        } else {
            found.extend(plan.scan(range)?);
        }
    }
    let Some(ix) = best.index else {
        return found.into_iter().map(decode).collect();
    };
    ix.fetch(plan, desc, found)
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
