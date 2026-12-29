//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Read index definitions once per statement. Snapshot metadata follows
//! the same range and per-key validation as normal index lookups.

use super::{CATALOG, Index, Plan, RowError, TableDesc, index_name, owner};
use basisdb_mvcc::{KeyValue, txn::prefix_range};
use std::collections::BTreeMap;

pub(super) fn scan(plan: &mut Plan<'_>) -> Result<Vec<KeyValue>, RowError> {
    plan.scan(prefix_range(CATALOG.to_vec()))
}

pub(crate) fn all<'a>(
    plan: &mut Plan<'_>,
    tables: &'a [TableDesc],
) -> Result<Vec<(&'a TableDesc, Index)>, RowError> {
    let owners: BTreeMap<_, _> = tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let mut indexes = Vec::new();
    for record in scan(plan)? {
        plan.observe(&record);
        let name = owner(&record)?;
        let table = *owners
            .get(name)
            .ok_or_else(|| RowError::Corrupt(format!("index without table {name}")))?;
        let index = Index::bind(index_name(&record)?, table, &record.record.value)?;
        indexes.push((table, index));
    }
    Ok(indexes)
}
