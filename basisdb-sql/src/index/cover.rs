//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! An ordered index can supply a projection directly when it carries every
//! requested value. In particular, an interval sort key alone cannot tell a
//! calendar month from 30 days.

use super::{Index, Plan, RowError, TableDesc, keys};
use crate::logical::{LExpr, LType, Logical, SortKey};
use basisdb_mvcc::{KeyValue, Value, txn::prefix_range};

pub(crate) struct Ordered {
    table: TableDesc,
    alias: Option<String>,
    index: Index,
    slots: Vec<usize>,
}

/// A prefix in exactly the requested direction satisfies ORDER BY. Column
/// offsets in sort keys refer to the projection, not the underlying table.
pub(crate) fn ordered(plan: &mut Plan<'_>, query: &Logical) -> Result<Option<Ordered>, RowError> {
    let Logical::Sort { input, keys } = query else { return Ok(None) };
    let Logical::Project { input, exprs } = input.as_ref() else { return Ok(None) };
    let Logical::Scan { table, alias, .. } = input.as_ref() else { return Ok(None) };
    if crate::catalog::pg::columns(table).is_some() {
        return Ok(None);
    }
    let Some(columns) = exprs
        .iter()
        .map(|(_, e)| match e {
            LExpr::Column { index, .. } => Some(*index),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let table = plan.require_table(table)?;
    for index in super::load(plan, &table)?.0 {
        if index.filter.is_some()
            || index.hashed
            || index.kind.is_unique()
            || !index.provides(keys, &columns, &table)
        {
            continue;
        }
        let slots = columns
            .iter()
            .map(|c| index.include.iter().position(|i| i == c))
            .collect::<Option<_>>();
        if let Some(slots) = slots {
            return Ok(Some(Ordered { table, alias: alias.clone(), index, slots }));
        }
    }
    Ok(None)
}

impl Index {
    fn provides(&self, keys: &[SortKey], columns: &[usize], table: &TableDesc) -> bool {
        keys.iter().enumerate().all(|(pos, key)| {
            let col = columns[key.column];
            self.columns.get(pos) == Some(&col)
                && self.descending[pos] == key.desc
                && key.nulls_first == key.desc
                && !matches!(table.columns[col].ty.base(), LType::Timestamp | LType::Timestamptz)
        })
    }
}

impl Ordered {
    pub(crate) fn label(&self) -> String {
        let name = &self.table.name;
        let mut label = format!("Index Only Scan using {} on {name}", self.index.name);
        if let Some(alias) = &self.alias {
            label.push(' ');
            label.push_str(alias);
        }
        label
    }

    pub(crate) fn read(&self, plan: &mut Plan<'_>) -> Result<Vec<Vec<Value>>, RowError> {
        plan.scan(prefix_range(self.index.prefix()))?
            .into_iter()
            .map(|entry| {
                plan.observe(&entry);
                self.project(&entry)
            })
            .collect()
    }

    fn project(&self, entry: &KeyValue) -> Result<Vec<Value>, RowError> {
        let invalid =
            || RowError::Corrupt(format!("invalid covering entry in {}", self.index.name));
        let Value::List(values) = &entry.record.value else { return Err(invalid()) };
        if values.len() != self.index.include.len() {
            return Err(invalid());
        }
        self.index.owner_key(&self.table, entry)?;
        let mut parts = &entry.key[self.index.prefix().len()..];
        for (&column, &desc) in self.index.columns.iter().zip(&self.index.descending) {
            let part = keys::take_component(&mut parts, desc)?;
            if let Some(i) = self.index.include.iter().position(|&j| j == column) {
                let mut encoded = Vec::new();
                keys::append_ordered(&mut encoded, &values[i], false)?;
                if encoded.as_slice() != part.as_ref() {
                    return Err(invalid());
                }
            }
        }
        Ok(self.slots.iter().map(|&i| values[i].clone()).collect())
    }
}
