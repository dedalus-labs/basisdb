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

mod selection;

use std::collections::BTreeSet;
use std::ops::Bound;

use basisdb_core::Value;
use basisdb_core::catalog::{self, Description, Kind};
use basisdb_core::keys::{prefix, single};
use basisdb_core::record::KeyValue;
use basisdb_core::txn::{Compare, CompareResult, KeyRange, Op, Target, Txn};
use basisdb_core::write::{WriteError, delete_row, put_row};
use basisdb_storage::Snapshot;

use crate::catalog::{TableDesc, TableSchema};
use crate::kv::keys;
use crate::logical::LExpr;
use crate::rows::{RowError, eval, keeps};

use selection::pin_keys;

/// The most rows one statement changes: each takes a compare and an op, and
/// a transaction holds at most 1,024 of each.
pub const MAX_STATEMENT_ROWS: usize = 1000;

/// Rows read from the store per page.
const ROW_PAGE: usize = 1000;

/// A statement's reads and writes, and the compares its reads imply.
pub(crate) struct Plan<'a, S> {
    /// The snapshot every read of the statement sees.
    pin: &'a S,
    /// One version compare per key read or written.
    compares: Vec<Compare>,
    /// The keys `compares` already covers, so a key read then written
    /// compares once.
    compared: BTreeSet<Vec<u8>>,
    /// The writes, applied together when every compare holds.
    ops: Vec<Op>,
}

impl<'a, S: Snapshot> Plan<'a, S> {
    pub(crate) fn new(pin: &'a S) -> Self {
        Self { pin, compares: Vec::new(), compared: BTreeSet::new(), ops: Vec::new() }
    }

    /// The key as the snapshot holds it. The commit requires it unchanged.
    pub(crate) async fn get(&mut self, key: Vec<u8>) -> Result<Option<KeyValue>, RowError> {
        let found = self.pin.get(&key).await.map_err(read_error)?;
        self.compare(key, found.as_ref());
        Ok(found)
    }

    /// Every live key in `range`. The commit requires none changed or new.
    pub(crate) async fn scan(&mut self, range: KeyRange) -> Result<Vec<KeyValue>, RowError> {
        let newer = Target::Mod(self.pin.version().saturating_add(1));
        self.compares.push(Compare {
            keys: range.clone(),
            target: newer,
            result: CompareResult::Less,
        });

        let mut start = range.0.clone();
        let mut out = Vec::new();
        loop {
            let page = self
                .pin
                .scan(&(start.clone(), range.1.clone()), ROW_PAGE)
                .await
                .map_err(read_error)?;
            if let Some(last) = page.kvs.last() {
                start = Bound::Excluded(last.key.clone());
            }
            out.extend(page.kvs);
            if !page.more {
                return Ok(out);
            }
        }
    }

    /// Writes `value` at `key`, which the statement read as `seen`.
    pub(crate) fn put(&mut self, key: Vec<u8>, value: Value, seen: Option<&KeyValue>) {
        self.compare(key.clone(), seen);
        self.ops.push(Op::Put { key, value });
    }

    /// Deletes `seen.key`, which the statement read as `seen`.
    pub(crate) fn delete(&mut self, seen: &KeyValue) {
        self.compare(seen.key.clone(), Some(seen));
        self.ops.push(Op::DeleteRange { keys: single(seen.key.clone()) });
    }

    /// Deletes every key in `range`.
    pub(crate) fn delete_range(&mut self, range: KeyRange) {
        self.ops.push(Op::DeleteRange { keys: range });
    }

    /// The transaction, or `None` when the statement writes nothing.
    pub(crate) fn into_txn(self) -> Option<Txn> {
        (!self.ops.is_empty()).then(|| Txn {
            compares: self.compares,
            success: self.ops,
            failure: Vec::new(),
        })
    }

    fn compare(&mut self, key: Vec<u8>, seen: Option<&KeyValue>) {
        if self.compared.insert(key.clone()) {
            let target = Target::Mod(seen.map_or(0, |kv| kv.mod_revision));
            self.compares.push(Compare { keys: single(key), target, result: CompareResult::Equal });
        }
    }

    async fn dataset(
        &mut self,
        name: &str,
    ) -> Result<Option<(KeyValue, KeyValue, i64, Description)>, RowError> {
        let Some(entry) = self.get(catalog::name(name)).await? else { return Ok(None) };
        let id = catalog::dataset_id(&entry.record.value).map_err(corrupt)?;
        let stored = self
            .get(catalog::description(id))
            .await?
            .ok_or_else(|| RowError::Corrupt(format!("dataset {id} has no description")))?;
        let description = Description::decode(&stored.record.value).map_err(corrupt)?;
        Ok(Some((entry, stored, id, description)))
    }

    pub(crate) async fn describe(&mut self, name: &str) -> Result<Option<TableSchema>, RowError> {
        let Some((_, _, id, description)) = self.dataset(name).await? else { return Ok(None) };
        match description.kind {
            Kind::Table => {
                TableDesc::from_description(name, id, description).map(TableSchema::Rows).map(Some)
            }
            Kind::Documents => Ok(Some(TableSchema::Documents(id))),
        }
    }

    pub(crate) async fn require_table(&mut self, name: &str) -> Result<TableDesc, RowError> {
        match self.describe(name).await? {
            Some(TableSchema::Rows(desc)) => Ok(desc),
            Some(TableSchema::Documents(_)) => {
                Err(RowError::Unsupported(format!("writes to document table {name}")))
            }
            None => Err(RowError::UndefinedTable(name.to_owned())),
        }
    }

    /// The rows that can pass `filter`: those at the primary keys it pins,
    /// or else the whole table. The caller still applies the filter.
    pub(crate) async fn read(
        &mut self,
        desc: &TableDesc,
        filter: Option<&LExpr>,
    ) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
        let found = match filter.map(|pred| pin_keys(desc, pred)).transpose()?.flatten() {
            Some(keys) => {
                if keys.len() > MAX_STATEMENT_ROWS {
                    return Err(RowError::TooManyRows {
                        rows: keys.len(),
                        limit: MAX_STATEMENT_ROWS,
                    });
                }
                let mut found = Vec::new();
                for key in keys {
                    if let Some(row) = self.get(key).await? {
                        found.push(row);
                    }
                }
                found
            }
            None => self.scan(keys::rows(desc.id)).await?,
        };

        let mut rows = Vec::with_capacity(found.len());
        for kv in found {
            let row = keys::decode_row(desc, &kv.record.value)?;
            rows.push((kv, row));
        }
        Ok(rows)
    }

    /// The rows `filter` keeps, at most [`MAX_STATEMENT_ROWS`] of them.
    async fn select_matching(
        &mut self,
        desc: &TableDesc,
        filter: Option<&LExpr>,
    ) -> Result<Vec<(KeyValue, Vec<Value>)>, RowError> {
        let mut kept = Vec::new();
        for (kv, row) in self.read(desc, filter).await? {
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

pub(crate) async fn create(
    plan: &mut Plan<'_, impl Snapshot>,
    desc: &TableDesc,
) -> Result<(), RowError> {
    let name = catalog::name(&desc.name);
    if plan.get(name.clone()).await?.is_some() {
        return Err(RowError::DuplicateTable(desc.name.clone()));
    }
    let database = catalog::database();
    let schema = catalog::schema();
    if plan.get(database.clone()).await?.is_none() {
        plan.put(database, catalog::empty_map(), None);
    }
    if plan.get(schema.clone()).await?.is_none() {
        plan.put(schema, catalog::empty_map(), None);
    }
    let counter = catalog::next();
    let current = plan.get(counter.clone()).await?;
    let id = match current.as_ref().map(|row| &row.record.value) {
        None => 1,
        Some(Value::Int(id)) if *id > 0 => *id,
        _ => return Err(RowError::Corrupt("dataset counter".into())),
    };
    let next = id.checked_add(1).ok_or_else(|| RowError::Overflow("dataset id".into()))?;
    plan.put(counter, Value::Int(next), current.as_ref());
    plan.put(name, catalog::name_value(id), None);
    plan.put(catalog::description(id), desc.description().encode(), None);
    Ok(())
}

pub(crate) async fn drop(plan: &mut Plan<'_, impl Snapshot>, name: &str) -> Result<(), RowError> {
    let (entry, _, id, _) =
        plan.dataset(name).await?.ok_or_else(|| RowError::UndefinedTable(name.to_owned()))?;
    plan.delete_range(prefix(catalog::description(id)));
    plan.delete(&entry);
    Ok(())
}

pub(crate) async fn rename_table(
    plan: &mut Plan<'_, impl Snapshot>,
    name: &str,
    new: &str,
) -> Result<(), RowError> {
    let (entry, _, _, description) =
        plan.dataset(name).await?.ok_or_else(|| RowError::UndefinedTable(name.to_owned()))?;
    if description.kind == Kind::Documents
        && !new.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
    {
        return Err(RowError::Unsupported(
            "a document name must start with a lowercase letter".into(),
        ));
    }
    let key = catalog::name(new);
    if plan.get(catalog::schema()).await?.is_none() {
        return Err(RowError::Corrupt("dataset schema missing".into()));
    }
    if plan.get(key.clone()).await?.is_some() {
        return Err(RowError::DuplicateTable(new.to_owned()));
    }
    plan.put(key, entry.record.value.clone(), None);
    plan.delete(&entry);
    Ok(())
}

pub(crate) async fn rename_column(
    plan: &mut Plan<'_, impl Snapshot>,
    name: &str,
    old: &str,
    new: &str,
) -> Result<(), RowError> {
    let (_, stored, _, mut description) =
        plan.dataset(name).await?.ok_or_else(|| RowError::UndefinedTable(name.to_owned()))?;
    if description.kind != Kind::Table {
        return Err(RowError::Unsupported("renaming a document column".into()));
    }
    if description.columns.iter().any(|column| column.name == new) {
        return Err(RowError::DuplicateColumn(new.to_owned()));
    }
    let column = description
        .columns
        .iter_mut()
        .find(|column| column.name == old)
        .ok_or_else(|| RowError::UndefinedColumn(old.to_owned()))?;
    new.clone_into(&mut column.name);
    plan.put(stored.key.clone(), description.encode(), Some(&stored));
    Ok(())
}

pub(crate) async fn insert(
    plan: &mut Plan<'_, impl Snapshot>,
    table: &str,
    rows: &[Vec<LExpr>],
) -> Result<u64, RowError> {
    let desc = plan.require_table(table).await?;
    if rows.len() > MAX_STATEMENT_ROWS {
        return Err(RowError::TooManyRows { rows: rows.len(), limit: MAX_STATEMENT_ROWS });
    }

    let description = desc.description();
    let mut inserted = BTreeSet::new();
    for exprs in rows {
        let row = exprs.iter().map(|e| eval(e, &[])).collect::<Result<Vec<_>, _>>()?;
        let generated = if desc.primary_key.is_empty() {
            let mut id = [0; 16];
            getrandom::fill(&mut id).map_err(|e| RowError::Read(e.to_string()))?;
            Some(Value::Bytes(id.to_vec()))
        } else {
            None
        };
        let Op::Put { key, value } =
            put_row(desc.id, &description, keys::encode_row(&desc, &row), generated.as_ref())
                .map_err(|error| row_error(&desc, error))?
        else {
            return Err(RowError::Corrupt("row write is not a put".into()));
        };
        if plan.get(key.clone()).await?.is_some() || !inserted.insert(key.clone()) {
            let key = desc
                .primary_key
                .iter()
                .map(|&index| match &row[index] {
                    Value::Int(n) => n.to_string(),
                    Value::Str(s) => format!("'{s}'"),
                    value => format!("{value:?}"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            return Err(RowError::Unique { table: desc.name.clone(), key });
        }
        plan.put(key, value, None);
    }
    Ok(rows.len() as u64)
}

pub(crate) async fn update(
    plan: &mut Plan<'_, impl Snapshot>,
    table: &str,
    sets: &[(usize, LExpr)],
    filter: Option<&LExpr>,
) -> Result<u64, RowError> {
    let desc = plan.require_table(table).await?;
    let matched = plan.select_matching(&desc, filter).await?;
    for (seen, old) in &matched {
        let mut new = old.clone();
        for (index, expr) in sets {
            new[*index] = eval(expr, old)?;
        }
        let generated = if desc.primary_key.is_empty() {
            Some(Value::Bytes(
                basisdb_core::keys::decode_bytes(
                    seen.key
                        .strip_prefix(catalog::row_prefix(desc.id).as_slice())
                        .ok_or_else(|| RowError::Corrupt("row prefix".into()))?,
                )
                .map_err(corrupt)?,
            ))
        } else {
            None
        };
        let Op::Put { key, value } = put_row(
            desc.id,
            &desc.description(),
            keys::encode_row(&desc, &new),
            generated.as_ref(),
        )
        .map_err(|error| row_error(&desc, error))?
        else {
            return Err(RowError::Corrupt("row write is not a put".into()));
        };
        plan.put(key, value, Some(seen));
    }
    Ok(matched.len() as u64)
}

pub(crate) async fn delete(
    plan: &mut Plan<'_, impl Snapshot>,
    table: &str,
    filter: Option<&LExpr>,
) -> Result<u64, RowError> {
    let desc = plan.require_table(table).await?;
    let matched = plan.select_matching(&desc, filter).await?;
    let description = desc.description();
    for (seen, _) in &matched {
        plan.compare(seen.key.clone(), Some(seen));
        plan.ops.push(
            delete_row(desc.id, &description, &seen.key)
                .map_err(|error| row_error(&desc, error))?,
        );
    }
    Ok(matched.len() as u64)
}

fn row_error(table: &TableDesc, error: WriteError) -> RowError {
    match error {
        WriteError::Null(column) => RowError::NotNull { table: table.name.clone(), column },
        other => RowError::Unsupported(other.to_string()),
    }
}

fn corrupt(error: impl std::fmt::Display) -> RowError {
    RowError::Corrupt(error.to_string())
}

fn read_error(error: impl std::fmt::Display) -> RowError {
    RowError::Read(error.to_string())
}
