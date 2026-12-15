//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Lowers each SQL statement to reads at one snapshot and, for a write, one
//! KV transaction.
//!
//! One rule makes every statement serializable: each read is validated at
//! commit. A read by key compares that key's version as seen, absent
//! included. A read of the whole table compares that nothing in it is newer
//! than the snapshot, which catches every change and every new row. A delete
//! hides from that range compare, so each written key also compares its own
//! version.
//!
//! A row a statement reads but leaves alone still counts. A concurrent write
//! can turn it into a row the filter keeps, so skipping the check lets two
//! updates each miss the other's change. A filter that pins the primary key
//! reads only those keys, so such statements conflict only on the keys they
//! name.
//!
//! A failed compare means another statement got there first, and the client
//! retries. Nothing here retries or waits.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, RangeBounds};

use basisdb_mvcc::{Compare, CompareResult, KeyRange, KeyValue, Op, Record, Target, Txn, Value};

use crate::catalog::{ColumnDefault, TableDesc};
use crate::kv::{Snapshot, keys};
use crate::logical::{LExpr, LType};
use crate::rows::{RowError, eval, keeps};
use crate::{
    index, schema,
    session::{Output, Tag},
};

/// The most rows one statement changes: each takes a compare and an op, and
/// a transaction holds at most 1,024 of each.
pub const MAX_STATEMENT_ROWS: usize = 1000;

/// Rows read from the store per page.
const ROW_PAGE: usize = 1000;

/// Reads and mutations accumulated against one transaction snapshot.
pub(crate) struct Batch {
    timestamp: i64,
    compares: Vec<Compare>,
    compared: BTreeSet<Vec<u8>>,
    // A transaction writes each key at most once, even after several SQL updates.
    changes: BTreeMap<Vec<u8>, Option<Value>>,
    deletes: Vec<KeyRange>,
}

impl Default for Batch {
    fn default() -> Self {
        Self {
            timestamp: crate::time::now_micros(),
            compares: Vec::new(),
            compared: BTreeSet::new(),
            changes: BTreeMap::new(),
            deletes: Vec::new(),
        }
    }
}

impl Batch {
    pub(crate) fn into_txn(self) -> Option<Txn> {
        if self.changes.is_empty() && self.deletes.is_empty() {
            return None;
        }
        let mut success: Vec<_> =
            self.deletes.into_iter().map(|keys| Op::DeleteRange { keys }).collect();
        success.extend(self.changes.into_iter().map(|(key, value)| match value {
            Some(value) => Op::Put { key, value },
            None => Op::DeleteRange { keys: keys::single(key) },
        }));
        Some(Txn { compares: self.compares, success, failure: Vec::new() })
    }

    fn compare(&mut self, key: Vec<u8>, seen: Option<&KeyValue>) {
        if self.compared.insert(key.clone()) {
            let target = Target::Mod(seen.map_or(0, |kv| kv.mod_revision));
            self.compares.push(Compare {
                keys: keys::single(key),
                target,
                result: CompareResult::Equal,
            });
        }
    }
}

/// A statement reads the current snapshot overlaid with this connection's writes.
pub(crate) struct Plan<'a> {
    pin: &'a dyn Snapshot,
    batch: &'a mut Batch,
    explicit: bool,
}

// Staged rows have no committed revision. Their first write already registered
// the real comparison, so these local revisions never enter a KV transaction.
fn staged(key: Vec<u8>, value: Value) -> KeyValue {
    KeyValue { key, mod_revision: 0, record: Record { value, create_revision: 0, version: 0 } }
}

impl<'a> Plan<'a> {
    pub(crate) fn new(pin: &'a dyn Snapshot, batch: &'a mut Batch, explicit: bool) -> Self {
        Self { pin, batch, explicit }
    }

    pub(crate) fn timestamp(&self) -> i64 {
        self.batch.timestamp
    }

    pub(crate) fn snapshot(&self) -> &dyn Snapshot {
        self.pin
    }

    pub(crate) fn pending(&self, key: &[u8]) -> bool {
        self.batch.changes.contains_key(key)
    }

    /// The key as this transaction sees it. The commit validates its first read.
    pub(crate) fn get(&mut self, key: Vec<u8>) -> Result<Option<KeyValue>, RowError> {
        if let Some(value) = self.batch.changes.get(&key) {
            return Ok(value.clone().map(|v| staged(key, v)));
        }
        if self.batch.deletes.iter().any(|range| range.contains(&key)) {
            return Ok(None);
        }
        let found = self.pin.get(&key)?;
        self.batch.compare(key, found.as_ref());
        Ok(found)
    }

    /// Every live key in range, including earlier writes in this transaction.
    pub(crate) fn scan(&mut self, range: KeyRange) -> Result<Vec<KeyValue>, RowError> {
        self.batch.compares.push(Compare {
            keys: range.clone(),
            target: Target::Mod(self.pin.version() + 1),
            result: CompareResult::Less,
        });
        let mut start = range.0.clone();
        let mut out = Vec::new();
        loop {
            let page = self.pin.scan(&(start.clone(), range.1.clone()), ROW_PAGE)?;
            if let Some(last) = page.kvs.last() {
                start = Bound::Excluded(last.key.clone());
            }
            out.extend(page.kvs);
            if !page.more {
                break;
            }
        }
        let changes = &self.batch.changes;
        if changes.is_empty() && self.batch.deletes.is_empty() {
            return Ok(out);
        }
        out.retain(|kv| {
            !changes.contains_key(&kv.key)
                && !self.batch.deletes.iter().any(|r| r.contains(&kv.key))
        });
        for (key, value) in changes.range(range) {
            if let Some(value) = value {
                out.push(staged(key.clone(), value.clone()));
            }
        }
        out.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    pub(crate) fn put(&mut self, key: Vec<u8>, value: Value, seen: Option<&KeyValue>) {
        self.batch.compare(key.clone(), seen);
        self.batch.changes.insert(key, Some(value));
    }

    /// Stage `key` inside a range this transaction already scanned, so that
    /// scan's compare covers it. Returns false, writing nothing, when this
    /// transaction already holds a live value for the key.
    pub(crate) fn put_scanned(&mut self, key: Vec<u8>, value: Value) -> bool {
        let slot = self.batch.changes.entry(key).or_default();
        if slot.is_some() {
            return false;
        }
        *slot = Some(value);
        true
    }

    pub(crate) fn delete(&mut self, seen: &KeyValue) {
        self.batch.compare(seen.key.clone(), Some(seen));
        self.batch.changes.insert(seen.key.clone(), None);
    }

    pub(crate) fn delete_range(&mut self, range: KeyRange) -> Result<(), RowError> {
        if self.explicit {
            // A later statement can recreate the relation and reuse the
            // same keys. Fold each deletion into the corresponding write
            // because a KV transaction must touch each key only once.
            for entry in self.scan(range)? {
                self.delete(&entry);
            }
        } else {
            self.batch.deletes.push(range);
        }
        Ok(())
    }

    /// The table `name`, or `None` when it does not exist.
    pub(crate) fn describe(&mut self, name: &str) -> Result<Option<TableDesc>, RowError> {
        self.get(keys::descriptor(name))?
            .map(|kv| keys::decode_descriptor(&kv.record.value))
            .transpose()
    }

    /// The table `name`, which must exist.
    pub(crate) fn require_table(&mut self, name: &str) -> Result<TableDesc, RowError> {
        self.describe(name)?.ok_or_else(|| RowError::UndefinedTable(name.to_owned()))
    }

    /// Read exact keys, a leading key prefix, or the full table. The caller
    /// still checks all predicates on the candidate rows.
    pub(crate) fn read(
        &mut self,
        desc: &TableDesc,
        filter: Option<&LExpr>,
    ) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
        self.read_using(desc, filter, None)
    }

    pub(crate) fn observe(&mut self, seen: &KeyValue) {
        self.batch.compare(seen.key.clone(), Some(seen));
    }

    fn read_using(
        &mut self,
        desc: &TableDesc,
        filter: Option<&LExpr>,
        indexes: Option<&index::Indexes>,
    ) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
        let rows = index::candidates(self, desc, filter, indexes)?;
        if self.explicit {
            // Range compares detect inserts and updates. Also pin visible
            // rows to detect deletes after a transactional read.
            for (kv, row) in &rows {
                if filter.map_or(Ok(true), |pred| keeps(pred, row))? {
                    self.observe(kv);
                }
            }
        }
        Ok(rows)
    }

    /// The rows `filter` keeps, at most [`MAX_STATEMENT_ROWS`] of them.
    fn select_matching(
        &mut self,
        desc: &TableDesc,
        indexes: &index::Indexes,
        filter: Option<&LExpr>,
    ) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
        let mut kept = Vec::new();
        for (kv, row) in self.read_using(desc, filter, Some(indexes))? {
            if filter.map_or(Ok(true), |pred| keeps(pred, &row))? {
                kept.push((kv, row));
            }
        }

        if kept.len() > MAX_STATEMENT_ROWS {
            return Err(RowError::TooManyRows { rows: kept.len(), limit: MAX_STATEMENT_ROWS });
        }
        Ok(kept)
    }
}

pub(crate) fn create(
    plan: &mut Plan<'_>,
    desc: &TableDesc,
    documents: &BTreeSet<String>,
) -> Result<(), RowError> {
    if documents.contains(&desc.name)
        || plan.describe(&desc.name)?.is_some()
        || index::exists(plan, &desc.name)?
        || crate::view::exists(plan, &desc.name)?
    {
        return Err(RowError::DuplicateTable(desc.name.clone()));
    }
    plan.put(keys::descriptor(&desc.name), keys::encode_descriptor(desc)?, None);
    for (index, column) in desc.columns.iter().enumerate() {
        if column.default == Some(ColumnDefault::Identity) {
            let key = schema::identity_key(&desc.name, index);
            if plan.get(key.clone())?.is_some() {
                return Err(RowError::Corrupt("orphan identity counter".into()));
            }
            plan.put(key, Value::Int(0), None);
        }
    }
    Ok(())
}

pub(crate) fn drop(plan: &mut Plan<'_>, name: &str, if_exists: bool) -> Result<(), RowError> {
    let Some(seen) = plan.get(keys::descriptor(name))? else {
        if crate::view::exists(plan, name)? {
            return Err(RowError::WrongObject { name: name.to_owned(), kind: "table" });
        }
        if if_exists {
            return Ok(());
        }
        return Err(RowError::UndefinedTable(name.to_owned()));
    };
    crate::view::check_drop(plan, name, "table")?;
    let desc = keys::decode_descriptor(&seen.record.value)?;
    for (idx, c) in desc.columns.iter().enumerate() {
        if c.default == Some(ColumnDefault::Identity)
            && let Some(counter) = plan.get(schema::identity_key(name, idx))?
        {
            plan.delete(&counter);
        }
    }
    index::drop_table(plan, name)?;
    plan.delete_range(keys::rows(name))?;
    plan.delete(&seen);
    Ok(())
}

pub(crate) fn insert(
    plan: &mut Plan<'_>,
    desc: &TableDesc,
    rows: Vec<Vec<Option<Value>>>,
    returning: &[usize],
    conflict: Option<&(usize, LExpr)>,
) -> Result<Output, RowError> {
    if rows.len() > MAX_STATEMENT_ROWS {
        return Err(RowError::TooManyRows { rows: rows.len(), limit: MAX_STATEMENT_ROWS });
    }
    let indexes = index::load(plan, desc)?;
    let generated = crate::bind::generated::Generated::bind(desc)?;
    let mut inserted = BTreeSet::new();
    let mut output = Vec::new();
    let count = rows.len() as u64;
    for values in rows {
        let mut row = values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                value.map_or_else(|| schema::default_value(desc, index, plan.timestamp()), Ok)
            })
            .collect::<Result<Vec<_>, _>>()?;
        generated.apply(&mut row)?;
        check_row(desc, &mut row)?;
        let mut key = keys::row_prefix(&desc.name, desc.primary_key.iter().map(|&i| &row[i]))?;
        // A time-ordered hidden key keeps adjacent heap inserts together.
        // The leader generates it once, so replicas apply the same bytes.
        if desc.primary_key.is_empty() {
            key.extend_from_slice(uuid::Uuid::now_v7().as_bytes());
        }
        let seen = plan.get(key.clone())?;
        let repeated = !inserted.insert(key.clone());
        if repeated || (seen.is_some() && conflict.is_none()) {
            let pk =
                desc.primary_key.iter().map(|&i| render(&row[i])).collect::<Vec<_>>().join(", ");
            // Postgres refuses a second proposal for one key before choosing an action.
            if repeated && conflict.is_some() {
                return Err(RowError::ConflictTwice(pk));
            }
            return Err(RowError::Unique { table: desc.name.clone(), key: pk });
        }
        let original = if let (Some(previous), Some((idx, expr))) = (&seen, conflict) {
            let old = keys::decode_row(desc, &previous.record.value)?;
            row.clone_from(&old);
            row[*idx] = eval(expr, &old)?;
            generated.apply(&mut row)?;
            check_row(desc, &mut row)?;
            Some(old)
        } else {
            None
        };
        indexes.replace(plan, &key, original.as_deref(), Some(&row))?;
        plan.put(key, keys::encode_row(desc, &row), seen.as_ref());
        if !returning.is_empty() {
            output.push(returning.iter().map(|&i| row[i].clone()).collect());
        }
    }
    if returning.is_empty() {
        return Ok(Output::Affected { tag: Tag::Insert, rows: count });
    }
    let columns =
        returning.iter().map(|&i| (desc.columns[i].name.clone(), desc.columns[i].ty)).collect();
    Ok(Output::Rows { columns, rows: output })
}

pub(crate) fn update(
    plan: &mut Plan<'_>,
    table: &str,
    sets: &[(usize, LExpr)],
    filter: Option<&LExpr>,
) -> Result<u64, RowError> {
    let desc = plan.require_table(table)?;
    let indexes = index::load(plan, &desc)?;
    let matched = plan.select_matching(&desc, &indexes, filter)?;
    let generated = crate::bind::generated::Generated::bind(&desc)?;
    for (seen, old) in &matched {
        let mut new = old.clone();
        for (index, expr) in sets {
            new[*index] = eval(expr, old)?;
        }
        generated.apply(&mut new)?;
        check_row(&desc, &mut new)?;
        indexes.replace(plan, &seen.key, Some(old), Some(&new))?;
        plan.put(seen.key.clone(), keys::encode_row(&desc, &new), Some(seen));
    }
    Ok(matched.len() as u64)
}

pub(crate) fn delete(
    plan: &mut Plan<'_>,
    table: &str,
    filter: Option<&LExpr>,
) -> Result<u64, RowError> {
    let desc = plan.require_table(table)?;
    let indexes = index::load(plan, &desc)?;
    let matched = plan.select_matching(&desc, &indexes, filter)?;
    for (seen, old) in &matched {
        indexes.replace(plan, &seen.key, Some(old), None)?;
        plan.delete(seen);
    }
    Ok(matched.len() as u64)
}

/// VARCHAR limits count characters. Postgres permits excess trailing spaces.
pub(crate) fn check_row(desc: &TableDesc, row: &mut [Value]) -> Result<(), RowError> {
    for (column, value) in desc.columns.iter().zip(row) {
        if let Value::Int(n) = value {
            column.ty.check_integer(*n)?;
            if let LType::TimestampPrecision { digits, .. } = column.ty {
                *n = crate::temporal::round_timestamp(*n, digits).map_err(crate::SqlError::from)?;
            }
        }
        if column.not_null && *value == Value::Null {
            return Err(RowError::NotNull {
                table: desc.name.clone(),
                column: column.name.clone(),
            });
        }
        if let Some(max) = column.max_chars
            && let Value::Str(text) = value
        {
            text.truncate(crate::input::varchar_end(text, max)?);
        }
    }
    Ok(())
}

/// A key value as SQL writes it, for error messages.
fn render(value: &Value) -> String {
    match value {
        Value::Int(n) => n.to_string(),
        Value::Str(s) => format!("'{s}'"),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::KvError;
    use basisdb_mvcc::{Page, Version};

    struct Interrupted;

    impl Snapshot for Interrupted {
        fn version(&self) -> Version {
            7
        }

        fn get(&self, _: &[u8]) -> Result<Option<KeyValue>, KvError> {
            Err(KvError::Unavailable("descriptor read".into()))
        }

        fn scan(&self, range: &KeyRange, _: usize) -> Result<Page, KvError> {
            if matches!(range.0, Bound::Excluded(_)) {
                return Err(KvError::Internal("second page".into()));
            }
            Ok(Page { kvs: vec![staged(b"k".to_vec(), Value::Int(1))], more: true })
        }
    }

    /// A read failure must never authorize a create or expose a partial scan.
    #[test]
    fn distinguish_failed_reads_from_absence() {
        let mut batch = Batch::default();
        let mut plan = Plan::new(&Interrupted, &mut batch, true);
        assert!(matches!(plan.describe("grants"),Err(e) if e.sqlstate()=="57P03"));
        let page = plan.scan((Bound::Unbounded, Bound::Unbounded));
        assert!(matches!(page, Err(e) if e.sqlstate()=="XX000"));
        assert!(batch.into_txn().is_none());
    }
}
