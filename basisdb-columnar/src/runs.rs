//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Sort columns stored as runs.
//!
//! A sorted segment's key columns change value only at run boundaries, so
//! each record batch of one stores the end of every run of equal values and
//! the run's value, a few bytes per run rather than bits per row. A read
//! decodes either rows or one value per composite run. Every boundary
//! inside the batch is one of the segment's run ends, so the run table a
//! query trusts agrees with the values it reads.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, DictionaryArray, Int32Array, Int64Array};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer};
use arrow_schema::DataType;

/// One run: its end, counted from the batch's start, and its value, a
/// dictionary key, a boolean as 0 or 1, or an integer; `None` for null.
pub(crate) type Run = (u32, Option<i64>);

/// The runs of `array`, or `None` for a type that is not stored as runs.
pub(crate) fn encode(array: &ArrayRef) -> Option<Vec<Run>> {
    let value: Box<dyn Fn(usize) -> i64 + '_> = match array.data_type() {
        DataType::Dictionary(..) => {
            let keys = array.as_dictionary_opt::<Int32Type>()?.keys();
            Box::new(|row| i64::from(keys.value(row)))
        }
        DataType::Boolean => {
            let values = array.as_boolean();
            Box::new(|row| i64::from(values.value(row)))
        }
        DataType::Int64 => {
            let values = array.as_primitive::<Int64Type>();
            Box::new(|row| values.value(row))
        }
        _ => return None,
    };
    let mut runs: Vec<Run> = Vec::new();
    for row in 0..array.len() {
        let current = array.is_valid(row).then(|| value(row));
        match runs.last_mut() {
            Some((end, last)) if *last == current => *end += 1,
            _ => runs.push((u32::try_from(row + 1).ok()?, current)),
        }
    }
    Some(runs)
}

/// Expands a batch's runs into an array of `ty`, checking that they cover
/// `rows` and that each boundary before the last is in `table`, the
/// segment's run ends, once offset by `start`, the batch's first row.
pub(crate) fn decode(
    runs: &[Run],
    rows: usize,
    ty: &DataType,
    dictionary: Option<&ArrayRef>,
    table: &[u32],
    start: usize,
) -> Result<ArrayRef, String> {
    validate(runs, rows, table, start)?;
    materialize(runs, rows, ty, dictionary)
}

/// Retain one value per composite run. A column can stay constant across
/// several adjacent runs when a different sort column changes.
pub(crate) fn compact(
    runs: &mut [Run],
    ends: &[u32],
    ty: &DataType,
    dictionary: Option<&ArrayRef>,
) -> Result<ArrayRef, String> {
    let rows = ends.last().copied().unwrap_or_default() as usize;
    validate(runs, rows, ends, 0)?;
    let mut next = 0;
    for (end, _) in runs.iter_mut() {
        next += ends[next..].partition_point(|x| x <= end);
        *end = u32::try_from(next).map_err(|e| e.to_string())?;
    }
    materialize(runs, ends.len(), ty, dictionary)
}

fn validate(runs: &[Run], rows: usize, table: &[u32], start: usize) -> Result<(), String> {
    let mut previous = 0;
    for &(end, _) in runs {
        let end = end as usize;
        if end <= previous || end > rows {
            return Err("a column's runs do not rise within their batch".into());
        }
        let inner = end < rows;
        let absolute = u32::try_from(start + end).map_err(|error| error.to_string())?;
        if inner && table.binary_search(&absolute).is_err() {
            return Err("a sort column changes value inside a run".into());
        }
        previous = end;
    }
    if previous != rows {
        return Err("a column's runs do not cover their batch".into());
    }
    Ok(())
}

fn materialize(
    runs: &[Run],
    rows: usize,
    ty: &DataType,
    dictionary: Option<&ArrayRef>,
) -> Result<ArrayRef, String> {
    let lengths = || {
        let mut start = 0;
        runs.iter().map(move |&(end, value)| {
            let length = end as usize - start;
            start = end as usize;
            (length, value)
        })
    };
    let mut valid = BooleanBufferBuilder::new(rows);
    for (length, value) in lengths() {
        valid.append_n(length, value.is_some());
    }
    let nulls = Some(NullBuffer::new(valid.finish())).filter(|nulls| nulls.null_count() > 0);
    Ok(match (ty, dictionary) {
        (DataType::Dictionary(..), Some(dictionary)) => {
            let mut keys = Vec::with_capacity(rows);
            for (length, value) in lengths() {
                let key = i32::try_from(value.unwrap_or(0)).map_err(|error| error.to_string())?;
                keys.resize(keys.len() + length, key);
            }
            let keys = Int32Array::new(keys.into(), nulls);
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(keys, Arc::clone(dictionary))
                    .map_err(|error| error.to_string())?,
            )
        }
        (DataType::Boolean, None) => {
            let mut values = BooleanBufferBuilder::new(rows);
            for (length, value) in lengths() {
                let value = match value {
                    None | Some(0) => false,
                    Some(1) => true,
                    Some(_) => return Err("a boolean run holds neither 0 nor 1".into()),
                };
                values.append_n(length, value);
            }
            Arc::new(BooleanArray::new(values.finish(), nulls))
        }
        (DataType::Int64, None) => {
            let mut values = Vec::with_capacity(rows);
            for (length, value) in lengths() {
                values.resize(values.len() + length, value.unwrap_or(0));
            }
            Arc::new(Int64Array::new(values.into(), nulls))
        }
        _ => return Err("a run column has an unsupported type".into()),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a failed operation fails the test")]
    use arrow_array::StringArray;

    use super::*;

    #[test]
    fn round_trips_each_type_with_nulls() {
        let dictionary: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let keys = Int32Array::from(vec![Some(1), Some(1), None, Some(0)]);
        let arrays: Vec<(ArrayRef, Option<&ArrayRef>)> = vec![
            (
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(keys, Arc::clone(&dictionary)).unwrap(),
                ),
                Some(&dictionary),
            ),
            (Arc::new(BooleanArray::from(vec![Some(true), None, None, Some(false)])), None),
            (Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(i64::MIN), None, Some(7)])), None),
        ];
        for (array, dictionary) in arrays {
            let runs = encode(&array).unwrap();
            let decoded =
                decode(&runs, 4, array.data_type(), dictionary, &[1, 2, 3, 4], 0).unwrap();
            assert_eq!(decoded.to_data(), array.to_data());
        }
        let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        assert_eq!(encode(&empty).unwrap(), []);
    }

    #[test]
    fn compact_splits_at_composite_boundaries() {
        let ty = DataType::Int64;
        let mut runs = [(5, Some(7)), (9, None)];
        let values = compact(&mut runs, &[2, 5, 6, 9], &ty, None).unwrap();
        let expected = Int64Array::from(vec![Some(7), Some(7), None, None]);
        assert_eq!(values.to_data(), expected.to_data());
        assert!(compact(&mut [(4, None), (9, Some(2))], &[5, 9], &ty, None).is_err());
    }

    #[test]
    fn rejects_runs_that_disagree_with_the_table_or_the_batch() {
        let ty = DataType::Int64;
        let runs = [(2, Some(1)), (4, Some(2))];
        assert!(decode(&runs, 4, &ty, None, &[2, 4], 0).is_ok());
        assert!(decode(&runs, 4, &ty, None, &[6, 8], 4).is_ok());
        assert!(decode(&runs, 4, &ty, None, &[4], 0).is_err(), "a break inside a run");
        assert!(decode(&runs, 5, &ty, None, &[2, 5], 0).is_err(), "rows left uncovered");
        assert!(decode(&[(2, None), (2, None)], 2, &ty, None, &[2], 0).is_err());
        assert!(decode(&[(1, Some(2))], 1, &DataType::Boolean, None, &[1], 0).is_err());
    }
}
