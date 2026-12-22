//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Grouped aggregation. Each output row is the group keys, then the
//! aggregates, the layout the binder's `regroup` addresses.

use std::collections::{HashMap, HashSet};

use basisdb_mvcc::Value;

use super::{Execution, RowError};
use crate::interval::Interval;
use crate::logical::{LAgg, LExpr, LType};

enum Acc {
    Float(crate::float::Total),
    Count(i64),
    Array(super::execute::Rows),
    Interval { total: Interval, count: u32 },
    Distinct { seen: HashSet<Value>, inner: Box<Acc> },
    Sum(Option<i128>),
    StringAgg(Option<String>),
    Avg { total: i128, count: u64 },
    Min(Option<Value>),
    Max(Option<Value>),
}

impl Acc {
    fn new(agg: &LAgg) -> Self {
        match agg {
            LAgg::CountStar | LAgg::Count(_) => Self::Count(0),
            LAgg::Distinct(agg) => {
                Self::Distinct { seen: HashSet::new(), inner: Box::new(Self::new(agg)) }
            }
            LAgg::Avg(e) | LAgg::Sum(e) if e.ty().is_float() => {
                Self::Float(crate::float::Total::default())
            }
            LAgg::Avg(e) | LAgg::Sum(e) if e.ty() == LType::Interval => {
                Self::Interval { total: Interval::default(), count: 0 }
            }
            LAgg::Array { .. } => Self::Array(Vec::new()),
            LAgg::Avg(_) => Self::Avg { total: 0, count: 0 },
            LAgg::Sum(_) => Self::Sum(None),
            LAgg::StringAgg(..) => Self::StringAgg(None),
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
            LAgg::Distinct(inner) => {
                let Self::Distinct { seen, inner: acc } = self else {
                    return Err(RowError::Corrupt("inconsistent distinct accumulator".into()));
                };
                let (LAgg::Count(e) | LAgg::Sum(e) | LAgg::Avg(e)) = inner.as_ref() else {
                    return Err(RowError::Unsupported(agg.to_string()));
                };
                let value = execution.eval(e, row)?;
                if value == Value::Null
                    || !seen.insert(super::numeric::identity(value.clone(), e.ty())?)
                {
                    return Ok(());
                }
                return acc.accumulate(inner, value);
            }
            LAgg::CountStar => Value::Bool(true),
            LAgg::Array { value, order, .. } => {
                let Self::Array(rows) = self else {
                    return Err(RowError::Corrupt("array aggregate".into()));
                };
                let value = execution.eval(value, row)?;
                rows.push(super::window::keyed(execution, order, row, value)?);
                return Ok(());
            }
            LAgg::Count(e)
            | LAgg::Avg(e)
            | LAgg::Sum(e)
            | LAgg::StringAgg(e, _)
            | LAgg::Min(e)
            | LAgg::Max(e) => execution.eval(e, row)?,
        };
        // Arrays retained NULL elements above. The remaining aggregates skip NULLs.
        if value == Value::Null {
            return Ok(());
        }
        self.accumulate(agg, value)
    }

    fn accumulate(&mut self, agg: &LAgg, value: Value) -> Result<(), RowError> {
        match (self, value) {
            (Self::Count(n), _) => *n += 1,
            (Self::Float(total), Value::Float(n)) => total.add(n, agg.ty())?,
            (Self::Interval { total, count }, Value::Bytes(bytes)) => {
                *total = total.add(Interval::decode(&bytes)?)?;
                *count = count.checked_add(1).ok_or(RowError::Limit("interval inputs"))?;
            }
            (Self::Float(_) | Self::Array(_) | Self::Interval { .. }, _) => {
                return Err(RowError::Corrupt("aggregate input".into()));
            }
            (Self::Distinct { .. }, _) => {
                return Err(RowError::Corrupt("nested distinct accumulator".into()));
            }
            (Self::StringAgg(output), value) => {
                let (LAgg::StringAgg(_, delimiter), Value::Str(text)) = (agg, value) else {
                    return Err(RowError::Corrupt("expected text in string_agg".into()));
                };
                if let Some(previous) = output {
                    previous.push_str(delimiter);
                    previous.push_str(&text);
                } else {
                    *output = Some(text);
                }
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

    fn finish(self, agg: &LAgg, planner: &mut crate::Planner) -> Result<Value, RowError> {
        Ok(match self {
            Self::Float(total) => total.finish(matches!(agg, LAgg::Avg(_))),
            Self::Interval { count: 0, .. }
            | Self::Sum(None)
            | Self::Min(None)
            | Self::Max(None) => Value::Null,
            Self::Interval { total, count } => {
                let result =
                    if matches!(agg, LAgg::Avg(_)) { total.div(f64::from(count))? } else { total };
                Value::Bytes(result.encode())
            }
            Self::Array(rows) if rows.is_empty() => Value::Null,
            Self::Array(rows) => {
                let LAgg::Array { order, .. } = agg else {
                    return Err(RowError::Corrupt("array order".into()));
                };
                Value::List(super::window::ordered(rows, order, planner)?)
            }
            Self::StringAgg(value) => value.map_or(Value::Null, Value::Str),
            Self::Count(n) => Value::Int(n),
            Self::Distinct { inner, .. } => {
                let LAgg::Distinct(agg) = agg else {
                    return Err(RowError::Corrupt("inconsistent distinct output".into()));
                };
                return inner.finish(agg, planner);
            }
            Self::Avg { total, count } => super::numeric::average(total, count)?,
            // Return compact integers while they fit. Only SUM(bigint) has
            // a NUMERIC result and can represent a wider exact integer.
            Self::Sum(Some(total)) => match i64::try_from(total) {
                Ok(n) => Value::Int(n),
                Err(_) if agg.ty() == LType::Numeric => Value::Str(total.to_string()),
                Err(_) => return Err(RowError::Overflow(format!("SUM = {total}"))),
            },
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
            for (acc, agg) in accs.into_iter().zip(aggs) {
                key.push(acc.finish(agg, execution.planner)?);
            }
            Ok(key)
        })
        .collect()
}
