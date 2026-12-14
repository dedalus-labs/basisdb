//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Grouped aggregation. Each output row is the group keys, then the
//! aggregates, the layout the binder's `regroup` addresses.

use std::collections::{HashMap, HashSet};

use basisdb_mvcc::Value;

use super::{Execution, RowError};
use crate::logical::{LAgg, LExpr};

enum Acc {
    Count(i64),
    Distinct(HashSet<Value>),
    Sum(Option<i128>),
    Avg { total: i128, count: u64 },
    Min(Option<Value>),
    Max(Option<Value>),
}

impl Acc {
    fn new(agg: &LAgg) -> Self {
        match agg {
            LAgg::CountStar | LAgg::Count(_) => Self::Count(0),
            LAgg::CountDistinct(_) => Self::Distinct(HashSet::new()),
            LAgg::Avg(_) => Self::Avg { total: 0, count: 0 },
            LAgg::Sum(_) => Self::Sum(None),
            LAgg::Min(_) => Self::Min(None),
            LAgg::Max(_) => Self::Max(None),
        }
    }

    fn add(
        &mut self,
        execution: &mut Execution<'_>,
        agg: &LAgg,
        row: &[Value],
    ) -> Result<(), RowError> {
        let value = match agg {
            LAgg::CountStar => Value::Bool(true),
            LAgg::Count(e)
            | LAgg::CountDistinct(e)
            | LAgg::Avg(e)
            | LAgg::Sum(e)
            | LAgg::Min(e)
            | LAgg::Max(e) => execution.eval(e, row)?,
        };
        // Every aggregate but COUNT(*) skips NULL inputs.
        if value == Value::Null {
            return Ok(());
        }
        match (self, value) {
            (Self::Count(n), _) => *n += 1,
            (Self::Distinct(seen), value) => {
                let LAgg::CountDistinct(expr) = agg else {
                    return Err(RowError::Corrupt("inconsistent distinct accumulator".into()));
                };
                seen.insert(super::numeric::identity(value, expr.ty())?);
            }
            (Self::Avg { total, count }, Value::Int(n)) => {
                // At most usize::MAX input rows, each a signed 64-bit integer.
                *total += i128::from(n);
                *count += 1;
            }
            (Self::Sum(total), Value::Int(n)) => *total = Some(total.unwrap_or(0) + i128::from(n)),
            (Self::Min(best) | Self::Max(best), value) => {
                let better = match best {
                    None => true,
                    Some(v) => {
                        let order = super::numeric::compare(&value, agg.ty(), v, agg.ty())?;
                        if matches!(agg, LAgg::Min(_)) { order.is_lt() } else { order.is_gt() }
                    }
                };
                if better {
                    *best = Some(value);
                }
            }
            (Self::Avg { .. } | Self::Sum(_), other) => {
                return Err(RowError::Unsupported(format!("integer aggregate over {other:?}")));
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Value, RowError> {
        Ok(match self {
            Self::Count(n) => Value::Int(n),
            Self::Distinct(seen) => Value::Int(i64::try_from(seen.len()).unwrap_or(i64::MAX)),
            Self::Sum(None) | Self::Min(None) | Self::Max(None) => Value::Null,
            Self::Avg { total, count } => super::numeric::average(total, count),
            Self::Sum(Some(total)) => Value::Int(
                i64::try_from(total).map_err(|_| RowError::Overflow(format!("SUM = {total}")))?,
            ),
            Self::Min(Some(v)) | Self::Max(Some(v)) => v,
        })
    }
}

/// Without group keys, an empty input still yields one row of aggregates.
pub(super) fn run(
    execution: &mut Execution<'_>,
    group: &[LExpr],
    aggs: &[LAgg],
    rows: Vec<Vec<Value>>,
) -> Result<Vec<Vec<Value>>, RowError> {
    let mut index: HashMap<Vec<Value>, usize> = HashMap::new();
    let mut groups: Vec<(Vec<Value>, Vec<Acc>)> = Vec::new();
    if group.is_empty() {
        index.insert(Vec::new(), 0);
        groups.push((Vec::new(), aggs.iter().map(Acc::new).collect()));
    }
    for row in rows {
        let key = group.iter().map(|e| execution.eval(e, &row)).collect::<Result<Vec<_>, _>>()?;
        let slot = *index
            .entry(super::numeric::key(&key, group.iter().map(LExpr::ty))?)
            .or_insert_with(|| {
                groups.push((key, aggs.iter().map(Acc::new).collect()));
                groups.len() - 1
            });
        for (acc, agg) in groups[slot].1.iter_mut().zip(aggs) {
            acc.add(execution, agg, &row)?;
        }
    }
    groups
        .into_iter()
        .map(|(mut key, accs)| {
            for acc in accs {
                key.push(acc.finish()?);
            }
            Ok(key)
        })
        .collect()
}
