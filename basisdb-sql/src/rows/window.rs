//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Order each partition without losing the original row positions.
//! Ordered aggregates put the input value in the same final payload slot.
use super::execute::{Row, Rows};
use super::{Execution, RowError, numeric, order};
use crate::logical::{LExpr, OrderTerm, SortKey, Window, WindowFunction};
use basisdb_mvcc::Value;
use std::collections::HashMap;

pub(super) fn keyed(
    execution: &mut Execution<'_>,
    keys: &[OrderTerm],
    row: &[Value],
    payload: Value,
) -> Result<Row, RowError> {
    let mut key = keys.iter().map(|k| execution.eval(&k.expr, row)).collect::<Result<Row, _>>()?;
    key.push(payload);
    Ok(key)
}

pub(super) fn ordered(
    rows: Rows,
    terms: &[OrderTerm],
    planner: &mut crate::Planner,
) -> Result<Vec<Value>, RowError> {
    let keys: Vec<_> = terms
        .iter()
        .enumerate()
        .map(|(column, k)| SortKey { column, desc: k.desc, nulls_first: k.nulls_first })
        .collect();
    let slots: Vec<_> = terms
        .iter()
        .enumerate()
        .map(|(index, k)| (String::new(), LExpr::Column { index, ty: k.expr.ty() }))
        .collect();
    let rows =
        if keys.is_empty() { rows } else { order::sort(rows, &keys, &slots, None, planner)? };
    rows.into_iter()
        .map(|mut row| row.pop().ok_or_else(|| RowError::Corrupt("absent order payload".into())))
        .collect()
}

pub(super) fn apply(
    execution: &mut Execution<'_>,
    windows: &[Window],
    mut rows: Rows,
) -> Result<Rows, RowError> {
    for window in windows {
        let mut groups: HashMap<Row, Rows> = HashMap::new();
        for (index, row) in rows.iter().enumerate() {
            let key = window
                .partition
                .iter()
                .map(|expr| execution.eval(expr, row))
                .collect::<Result<Row, _>>()?;
            let key = numeric::key(&key, window.partition.iter().map(LExpr::ty))?;
            let ordinal =
                i64::try_from(index).map_err(|_| RowError::Overflow("window ordinal".into()))?;
            groups.entry(key).or_default().push(keyed(
                execution,
                &window.order,
                row,
                Value::Int(ordinal),
            )?);
        }
        for group in groups.into_values() {
            let indices = ordered(group, &window.order, execution.planner)?
                .into_iter()
                .map(|ordinal| match ordinal {
                    Value::Int(n) => {
                        usize::try_from(n).map_err(|_| RowError::Overflow("window ordinal".into()))
                    }
                    _ => Err(RowError::Corrupt("non-integer window ordinal".into())),
                })
                .collect::<Result<Vec<_>, _>>()?;
            for (offset, &position) in indices.iter().enumerate() {
                let result = match &window.function {
                    WindowFunction::RowNumber => Value::Int(
                        i64::try_from(offset + 1)
                            .map_err(|_| RowError::Overflow("row_number".into()))?,
                    ),
                    WindowFunction::Offset { value, distance, default } => {
                        let delta = isize::try_from(*distance)
                            .map_err(|_| RowError::Overflow("window offset".into()))?;
                        match offset.checked_add_signed(delta).and_then(|i| indices.get(i)) {
                            Some(&index) => execution.eval(value, &rows[index])?,
                            None => match default {
                                Some(expr) => execution.eval(expr, &rows[position])?,
                                None => Value::Null,
                            },
                        }
                    }
                };
                rows[position].push(result);
            }
        }
    }
    Ok(rows)
}
