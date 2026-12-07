//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Derive point reads from predicates that constrain every key component.

use std::collections::{BTreeMap, BTreeSet};

use basisdb_core::Value;

use crate::catalog::TableDesc;
use crate::kv::keys;
use crate::logical::{CmpOp, LExpr, Literal};
use crate::rows::{RowError, to_value};

/// The primary keys `pred` allows, when it allows only finitely many. The
/// filter still runs on every row read, so the keys only need to cover the
/// rows it keeps.
pub(super) fn pin_keys(
    desc: &TableDesc,
    pred: &LExpr,
) -> Result<Option<BTreeSet<Vec<u8>>>, RowError> {
    let [primary] = desc.primary_key.as_slice() else {
        return pin_composite_key(desc, pred);
    };
    let is_pk = |e: &LExpr| matches!(e, LExpr::Column { index, .. } if index == primary);
    // A NULL literal matches no key.
    let row_key = |lit: &Literal| match to_value(lit) {
        Value::Null => Ok(None),
        value => keys::row(desc.id, &[value]).map(Some),
    };

    Ok(match pred {
        LExpr::Cmp { op: CmpOp::Eq, left, right } => match (&**left, &**right) {
            (pk, LExpr::Lit(lit)) | (LExpr::Lit(lit), pk) if is_pk(pk) => {
                Some(row_key(lit)?.into_iter().collect())
            }
            _ => None,
        },
        LExpr::In(e, list) if is_pk(e) => {
            let mut keys = BTreeSet::new();
            for lit in list {
                keys.extend(row_key(lit)?);
            }
            Some(keys)
        }
        // A conjunction keeps no more than its most selective pinned item.
        LExpr::And(items) => {
            let mut best: Option<BTreeSet<Vec<u8>>> = None;
            for item in items {
                if let Some(keys) = pin_keys(desc, item)?
                    && best.as_ref().is_none_or(|b| keys.len() < b.len())
                {
                    best = Some(keys);
                }
            }
            best
        }
        // A disjunction is pinned only when every branch is.
        LExpr::Or(items) => {
            let mut all = BTreeSet::new();
            for item in items {
                match pin_keys(desc, item)? {
                    Some(keys) => all.extend(keys),
                    None => return Ok(None),
                }
            }
            Some(all)
        }
        _ => None,
    })
}

fn pin_composite_key(
    desc: &TableDesc,
    pred: &LExpr,
) -> Result<Option<BTreeSet<Vec<u8>>>, RowError> {
    if desc.primary_key.is_empty() {
        return Ok(None);
    }
    if let LExpr::Or(items) = pred {
        let mut keys = BTreeSet::new();
        for item in items {
            let Some(branch) = pin_composite_key(desc, item)? else { return Ok(None) };
            keys.extend(branch);
        }
        return Ok(Some(keys));
    }
    let mut values = BTreeMap::new();
    collect_key_equalities(pred, &mut values);
    let Some(key) = desc
        .primary_key
        .iter()
        .map(|column| values.get(column).cloned())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    if key.contains(&Value::Null) {
        return Ok(Some(BTreeSet::new()));
    }
    Ok(Some(BTreeSet::from([keys::row(desc.id, &key)?])))
}

fn collect_key_equalities(pred: &LExpr, values: &mut BTreeMap<usize, Value>) {
    match pred {
        LExpr::And(items) => {
            for item in items {
                collect_key_equalities(item, values);
            }
        }
        LExpr::Cmp { op: CmpOp::Eq, left, right } => {
            if let (LExpr::Column { index, .. }, LExpr::Lit(literal))
            | (LExpr::Lit(literal), LExpr::Column { index, .. }) = (&**left, &**right)
            {
                values.insert(*index, to_value(literal));
            }
        }
        _ => {}
    }
}
