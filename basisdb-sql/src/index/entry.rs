//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Encode and recover the same row address for index reads and writes.

use super::{ENTRIES, Index, Plan, RowError, TableDesc, keys};
use basisdb_mvcc::{KeyValue, Value};
use std::ops::RangeBounds;

impl Index {
    /// The full component after the hash distinguishes bucket collisions.
    pub(super) fn append(
        &self,
        out: &mut Vec<u8>,
        value: &Value,
        desc: bool,
    ) -> Result<(), RowError> {
        if !self.hashed {
            return keys::append_ordered(out, value, desc);
        }
        let mut encoded = Vec::new();
        keys::append_ordered(&mut encoded, value, false)?;
        out.extend_from_slice(&twox_hash::XxHash3_64::oneshot(&encoded).to_be_bytes());
        out.extend(encoded);
        Ok(())
    }

    pub(super) fn prefix(&self) -> Vec<u8> {
        [ENTRIES, self.name.as_bytes(), &[0]].concat()
    }

    /// An enforced unique key stores the row key. Other entries include
    /// any remaining primary-key fields so equal values can coexist, including NULLs.
    pub(super) fn entry(
        &self,
        key: &[u8],
        row: Option<&[Value]>,
    ) -> Result<Option<(Vec<u8>, Value)>, RowError> {
        let Some(row) = row else { return Ok(None) };
        if let Some((i, expected)) = &self.filter
            && row[*i] != *expected
        {
            return Ok(None);
        }
        let mut out = self.prefix();
        let mut enforce = self.kind.is_unique();
        for (&i, &desc) in self.columns.iter().zip(&self.descending) {
            enforce &= row[i] != Value::Null;
            self.append(&mut out, &row[i], desc)?;
        }
        let value = if enforce {
            Value::Bytes(key.to_vec())
        } else {
            if self.hidden {
                out.extend_from_slice(key);
            }
            for &i in &self.suffix {
                keys::append_key(&mut out, &row[i])?;
            }
            if self.include.is_empty() {
                Value::Null
            } else {
                Value::List(self.include.iter().map(|&i| row[i].clone()).collect())
            }
        };
        Ok(Some((out, value)))
    }

    pub(super) fn replace(
        &self,
        plan: &mut Plan<'_>,
        key: &[u8],
        old: Option<&[Value]>,
        new: Option<&[Value]>,
    ) -> Result<(), RowError> {
        let before = self.entry(key, old)?;
        let after = self.entry(key, new)?;
        if before == after {
            return Ok(());
        }
        if let Some((old, owner)) = before {
            let found =
                plan.get(old)?.filter(|seen| seen.record.value == owner).ok_or_else(|| {
                    RowError::Corrupt(format!("missing or misowned key in {}", self.name))
                })?;
            plan.delete(&found);
        }
        if let Some((next, value)) = after {
            if plan.get(next.clone())?.is_some() {
                let row = new.ok_or_else(|| RowError::Corrupt("missing index row".into()))?;
                return Err(self.duplicate(row));
            }
            plan.put(next, value, None);
        }
        Ok(())
    }

    /// The error for a second row that would own `row`'s entry.
    pub(super) fn duplicate(&self, row: &[Value]) -> RowError {
        let values = self
            .columns
            .iter()
            .map(|&i| match &row[i] {
                Value::Str(s) => s.clone(),
                Value::Int(n) => n.to_string(),
                Value::Float(n) => n.get().to_string(),
                v => format!("{v:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        RowError::UniqueIndex { name: self.name.clone(), columns: self.labels.join(", "), values }
    }
}

/// Read the row address without duplicating the primary key on disk. For
/// nonunique indexes the index columns and disambiguating suffix, together,
/// contain every component of the primary key.
impl Index {
    pub(super) fn owner_key(
        &self,
        desc: &TableDesc,
        entry: &KeyValue,
    ) -> Result<Vec<u8>, RowError> {
        let invalid = || RowError::Corrupt(format!("invalid row pointer in index {}", self.name));
        let root = self.prefix();
        let mut data = entry.key.strip_prefix(root.as_slice()).ok_or_else(invalid)?;
        if self.hashed {
            data = data.get(8..).ok_or_else(invalid)?;
        }
        let mut parts = vec![std::borrow::Cow::Borrowed(&[][..]); desc.columns.len()];
        let mut unique = self.kind.is_unique();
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
            if self.include.is_empty() && entry.record.value != Value::Null {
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
