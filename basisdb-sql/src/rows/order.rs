//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A stable ordering is a lexicographic order with the input ordinal as
//! its final key. Both physical implementations compare exactly those keys.

use super::execute::{Row, Rows};
use super::{RowError, numeric};
use crate::logical::{LExpr, LType, SortKey};
use crate::planner::{Choice, Planner};
use basisdb_mvcc::Value;
use bigdecimal::BigDecimal;
use std::cmp::Ordering;

enum Method {
    Full,
    Prefix(usize),
}

impl Method {
    fn choose(planner: &mut Planner, n: usize, limit: Option<usize>) -> Self {
        let work = |n: usize| u128::from(n.checked_ilog2().unwrap_or(0)) * (n as u128);
        let mut best = Choice { plan: Self::Full, cost: work(n) };
        if let Some(k) = limit
            && k < n
            && planner.charge()
        {
            // Partition first, then sort only the retained prefix.
            best.consider(2 * n as u128 + work(k), || Self::Prefix(k));
        }
        best.plan
    }
}

struct Key {
    spec: SortKey,
    decimals: Option<Vec<Option<BigDecimal>>>,
}

impl Key {
    fn compare(&self, (i, a): &(usize, Row), (j, b): &(usize, Row)) -> Ordering {
        let key = self.spec;
        if let Some(values) = &self.decimals {
            compare(values[*i].as_ref(), values[*j].as_ref(), key)
        } else {
            let (a, b) = (&a[key.column], &b[key.column]);
            compare((a != &Value::Null).then_some(a), (b != &Value::Null).then_some(b), key)
        }
    }
}

fn compare<T: Ord>(a: Option<&T>, b: Option<&T>, key: SortKey) -> Ordering {
    let null_side = if key.nulls_first { Ordering::Less } else { Ordering::Greater };
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, _) => null_side,
        (_, None) => null_side.reverse(),
        (Some(a), Some(b)) if key.desc => b.cmp(a),
        (Some(a), Some(b)) => a.cmp(b),
    }
}

pub(super) fn sort(
    rows: Rows,
    keys: &[SortKey],
    columns: &[(String, LExpr)],
    limit: Option<usize>,
    planner: &mut Planner,
) -> Result<Rows, RowError> {
    let keys = keys
        .iter()
        .map(|&spec| {
            let ty = columns[spec.column].1.ty().base();
            let decimals = if matches!(
                ty,
                LType::Numeric | LType::Interval | LType::Timestamp | LType::Timestamptz
            ) {
                Some(
                    rows.iter()
                        .map(|row| {
                            let v = &row[spec.column];
                            match (ty, v) {
                                (_, Value::Null) => Ok(None),
                                (LType::Timestamp | LType::Timestamptz, Value::Int(n)) => {
                                    Ok(Some(BigDecimal::from(crate::temporal::timestamp_key(*n))))
                                }
                                (LType::Interval, Value::Bytes(b)) => Ok(Some(BigDecimal::from(
                                    crate::interval::Interval::decode(b)?.key(),
                                ))),
                                _ => numeric::decimal(v).map(Some),
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                )
            } else {
                None
            };
            Ok(Key { spec, decimals })
        })
        .collect::<Result<Vec<_>, RowError>>()?;
    let compare = |a: &(usize, Row), b: &(usize, Row)| {
        keys.iter()
            .map(|key| key.compare(a, b))
            .find(|o| !o.is_eq())
            .unwrap_or_else(|| a.0.cmp(&b.0))
    };
    let mut ordered = rows.into_iter().enumerate().collect::<Vec<_>>();
    if let Method::Prefix(k) = Method::choose(planner, ordered.len(), limit) {
        ordered.select_nth_unstable_by(k, compare);
        ordered.truncate(k);
    }
    ordered.sort_unstable_by(compare);
    Ok(ordered.into_iter().map(|(_, row)| row).collect())
}
