//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Sorting a segment by its lowest-cardinality columns when it seals.
//!
//! The candidates are dictionary-encoded strings, booleans, and integers with
//! at most `INT_DISTINCT_CAP` distinct values. A candidate must have values in
//! at least half the rows. This keeps rarely present paths from consuming the
//! sort key's cardinality budget. Candidates join the key from the fewest
//! distinct values up, while the expected run length, the rows over
//! the product of the key's distinct counts, stays at least `RUN_FLOOR`.
//! Each row's key columns pack into one integer below that product, so one
//! stable counting sort orders the rows in linear time, and the bucket counts
//! are the runs: maximal ranges of rows equal on every key column. Stability
//! keeps arrival order within a run.

use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::ArrowError;
use hashbrown::HashSet;

use crate::plan::Path;
use crate::segment::{Column, ScalarType};

/// The least expected run length a key column may bring the key to.
pub(crate) const RUN_FLOOR: usize = 16;

/// The most distinct values an integer column may have to be a candidate.
/// Counting them stops here, so a column of distinct timestamps costs this
/// many hash inserts.
const INT_DISTINCT_CAP: usize = 256;

/// How a segment's rows are ordered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Order {
    /// The columns the rows sort by, most significant first. Empty when the
    /// rows are in arrival order.
    pub(crate) key: Vec<(Path, ScalarType)>,
    /// The end of each run, ascending, the last one the row count: every key
    /// column holds one value, or null, within a run. Empty when `key` is.
    pub(crate) ends: Vec<u32>,
}

impl Order {
    /// Builds an order from a key and its run ends, or `None` unless the
    /// ends rise strictly to `rows` and are empty exactly when the key is.
    pub(crate) fn new(key: Vec<(Path, ScalarType)>, ends: Vec<u32>, rows: usize) -> Option<Self> {
        let rising = ends.windows(2).all(|pair| pair[0] < pair[1]);
        let last = ends.last().map(|&end| end as usize);
        let valid = match (key.is_empty(), last) {
            (true, None) => true,
            (false, Some(last)) => rising && ends[0] > 0 && last == rows,
            _ => false,
        };
        valid.then_some(Self { key, ends })
    }

    pub fn key(&self) -> &[(Path, ScalarType)] {
        &self.key
    }

    pub fn ends(&self) -> &[u32] {
        &self.ends
    }

    /// Whether `(path, ty)` is a key column.
    pub(crate) fn contains(&self, path: &[String], ty: ScalarType) -> bool {
        self.key.iter().any(|(key, key_ty)| key == path && *key_ty == ty)
    }

    /// The runs of `rows`, counted from its start: a run that crosses either
    /// end of the range is cut there.
    pub(crate) fn slice(&self, rows: &Range<usize>) -> Self {
        if self.key.is_empty() || rows.is_empty() {
            return Self::default();
        }
        let ends = runs_within(&self.ends, rows)
            .map(|run| u32::try_from(run.end - rows.start).unwrap_or(u32::MAX))
            .collect();
        Self { key: self.key.clone(), ends }
    }
}

/// The runs that overlap `rows`, each cut to the range.
pub(crate) fn runs_within<'a>(
    ends: &'a [u32],
    rows: &Range<usize>,
) -> impl Iterator<Item = Range<usize>> + 'a {
    let (start, end) = (rows.start, rows.end);
    let first = ends.partition_point(|&run_end| run_end as usize <= start);
    let mut run_start = first.checked_sub(1).map_or(0, |index| ends[index] as usize);
    ends[first..].iter().map_while(move |&run_end| {
        let run = run_start.max(start)..(run_end as usize).min(end);
        run_start = run_end as usize;
        (run.start < end).then_some(run)
    })
}

/// The values a candidate column holds, so each row maps to a dense code.
enum Domain {
    /// Dictionary keys; a null row codes 0 and shifts the keys up by one.
    Dictionary { values: usize, nulls: bool },
    /// The codes of null, false and true; absent values code `u32::MAX`.
    Bool([u32; 3]),
    /// The distinct values, ascending; a null row codes 0 and shifts the
    /// ranks up by one.
    Int { values: Vec<i64>, nulls: bool },
}

impl Domain {
    fn of(column: &Column) -> Option<Self> {
        let array = &column.array;
        let nulls = array.null_count() > 0;
        match column.ty {
            ScalarType::Str => {
                let dictionary = array.as_dictionary_opt::<Int32Type>()?;
                Some(Self::Dictionary { values: dictionary.values().len(), nulls })
            }
            ScalarType::Bool => {
                let values = array.as_boolean();
                let trues = values.true_count();
                let present = [nulls, values.len() - values.null_count() > trues, trues > 0];
                let mut codes = [u32::MAX; 3];
                let mut next = 0;
                for (code, present) in codes.iter_mut().zip(present) {
                    if present {
                        *code = next;
                        next += 1;
                    }
                }
                Some(Self::Bool(codes))
            }
            ScalarType::Int => {
                let mut seen = HashSet::new();
                for value in array.as_primitive::<Int64Type>().iter().flatten() {
                    if seen.insert(value) && seen.len() > INT_DISTINCT_CAP {
                        return None;
                    }
                }
                let mut values: Vec<i64> = seen.into_iter().collect();
                values.sort_unstable();
                Some(Self::Int { values, nulls })
            }
            ScalarType::Float | ScalarType::Json => None,
        }
    }

    /// The number of codes, which counts the column's distinct values with
    /// null as one of them.
    fn distinct(&self) -> usize {
        match self {
            Self::Dictionary { values, nulls } => values + usize::from(*nulls),
            Self::Bool(codes) => codes.iter().filter(|&&code| code != u32::MAX).count(),
            Self::Int { values, nulls } => values.len() + usize::from(*nulls),
        }
    }

    /// Adds each row's code to `packed`, after scaling it by this domain's
    /// size, so the first column packed is the most significant.
    fn pack(&self, array: &ArrayRef, packed: &mut [u32]) {
        let size = u32::try_from(self.distinct()).unwrap_or(u32::MAX);
        let mut push = |row: usize, code: u32| packed[row] = packed[row] * size + code;
        match self {
            Self::Dictionary { nulls, .. } => {
                let keys = array.as_dictionary::<Int32Type>().keys();
                let shift = u32::from(*nulls);
                for (row, &key) in keys.values().iter().enumerate() {
                    let code = u32::try_from(key).unwrap_or(0) + shift;
                    push(row, if keys.is_valid(row) { code } else { 0 });
                }
            }
            Self::Bool(codes) => {
                let values = array.as_boolean();
                for row in 0..values.len() {
                    let value =
                        if values.is_valid(row) { 1 + usize::from(values.value(row)) } else { 0 };
                    push(row, codes[value]);
                }
            }
            Self::Int { values: distinct, nulls } => {
                let values = array.as_primitive::<Int64Type>();
                let shift = u32::from(*nulls);
                for (row, value) in values.iter().enumerate() {
                    let code = value.map_or(0, |value| {
                        let rank = distinct.partition_point(|&other| other < value);
                        u32::try_from(rank).unwrap_or(0) + shift
                    });
                    push(row, code);
                }
            }
        }
    }
}

/// The key columns for `columns`, by index, most significant first: the
/// candidates by distinct count, then column order, for as long as the
/// expected run length stays at least `RUN_FLOOR`.
fn choose(rows: usize, columns: &[Column]) -> Vec<(usize, Domain)> {
    if rows < RUN_FLOOR {
        return Vec::new();
    }
    let mut candidates: Vec<(usize, Domain)> = columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.array.null_count() <= rows / 2)
        .filter_map(|(index, column)| Domain::of(column).map(|domain| (index, domain)))
        .collect();
    candidates.sort_by_key(|(index, domain)| (domain.distinct(), *index));
    let mut product = 1_usize;
    let mut key = Vec::new();
    for (index, domain) in candidates {
        let next = product.saturating_mul(domain.distinct());
        if rows / next < RUN_FLOOR {
            break;
        }
        product = next;
        key.push((index, domain));
    }
    key
}

/// Sorts rows by `keys`, each below `buckets`, stably in O(rows + buckets).
/// Returns each sorted position's row and the end of each run of equal keys.
pub(crate) fn counting_sort(keys: &[u32], buckets: usize) -> (Vec<u32>, Vec<u32>) {
    let mut starts = vec![0_u32; buckets + 1];
    for &key in keys {
        starts[key as usize + 1] += 1;
    }
    let ends: Vec<u32> = starts
        .iter()
        .skip(1)
        .scan(0, |end, &count| {
            *end += count;
            Some((count, *end))
        })
        .filter(|&(count, _)| count > 0)
        .map(|(_, end)| end)
        .collect();
    for bucket in 0..buckets {
        starts[bucket + 1] += starts[bucket];
    }
    let mut order = vec![0_u32; keys.len()];
    for (row, &key) in keys.iter().enumerate() {
        let slot = &mut starts[key as usize];
        order[*slot as usize] = u32::try_from(row).unwrap_or(u32::MAX);
        *slot += 1;
    }
    (order, ends)
}

/// Chooses `columns`' sort key and sorts them by it. `columns` must be in
/// segment order, so ties between candidates break the same way every time.
pub(crate) fn sort(rows: usize, columns: Vec<Column>) -> Result<(Vec<Column>, Order), ArrowError> {
    let key = choose(rows, &columns);
    if key.is_empty() {
        return Ok((columns, Order::default()));
    }
    let mut packed = vec![0_u32; rows];
    let mut buckets = 1;
    for (index, domain) in &key {
        domain.pack(&columns[*index].array, &mut packed);
        buckets *= domain.distinct();
    }
    let (order, ends) = counting_sort(&packed, buckets);
    let identity = order.iter().enumerate().all(|(position, &row)| row as usize == position);
    let columns = if identity { columns } else { crate::segment::take_rows(columns, order)? };
    let key = key
        .into_iter()
        .map(|(index, _)| (columns[index].path.clone(), columns[index].ty))
        .collect();
    Ok((columns, Order { key, ends }))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a failed operation fails the test")]
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int64Array, StringArray};

    use super::*;
    use crate::segment::{InvalidLines, Segment};

    fn column(name: &str, ty: ScalarType, array: ArrayRef) -> Column {
        let array =
            if ty == ScalarType::Str { crate::segment::dictionary_encode(array) } else { array };
        Column { path: vec![name.into()], ty, array }
    }

    fn strings(values: impl IntoIterator<Item = Option<String>>) -> ArrayRef {
        Arc::new(values.into_iter().collect::<StringArray>())
    }

    fn names(columns: &[Column], key: &[(usize, Domain)]) -> Vec<String> {
        key.iter().map(|(index, _)| columns[*index].path[0].clone()).collect()
    }

    #[test]
    fn counting_sort_is_stable_and_reads_runs_from_counts() {
        let keys = [2, 0, 2, 1, 0, 2, 0];
        let (order, ends) = counting_sort(&keys, 4);
        assert_eq!(order, [1, 4, 6, 3, 0, 2, 5]);
        assert_eq!(ends, [3, 4, 7]);
        assert_eq!(counting_sort(&[], 1), (vec![], vec![]));
    }

    #[test]
    fn chooses_fewest_distinct_first_and_stops_at_the_floor() {
        let rows = 1024;
        let cycle = |n: usize| strings((0..rows).map(|row| Some(format!("v{}", row % n))));
        let columns = vec![
            column("a", ScalarType::Str, cycle(8)),
            column("b", ScalarType::Str, cycle(2)),
            column("c", ScalarType::Str, cycle(4)),
            column("d", ScalarType::Str, cycle(16)),
        ];
        // 2 * 4 * 8 = 64 leaves runs of 16; adding 16 values would leave 1.
        assert_eq!(names(&columns, &choose(rows, &columns)), ["b", "c", "a"]);
        assert!(choose(15, &columns[..1]).is_empty(), "too few rows for any run of 16");
    }

    #[test]
    fn ties_break_by_column_order_and_null_counts_as_a_value() {
        let rows = 256;
        let flags: ArrayRef =
            Arc::new((0..rows).map(|row| Some(row % 2 == 0)).collect::<BooleanArray>());
        let with_null = strings((0..rows).map(|row| (row % 2 == 0).then(|| "x".to_owned())));
        let columns = vec![
            column("p", ScalarType::Bool, flags),
            column("q", ScalarType::Str, with_null),
            column("r", ScalarType::Int, Arc::new(Int64Array::from(vec![7; rows]))),
        ];
        let key = choose(rows, &columns);
        assert_eq!(names(&columns, &key), ["r", "p", "q"]);
        assert_eq!(key.iter().map(|(_, domain)| domain.distinct()).collect::<Vec<_>>(), [1, 2, 2]);
    }

    #[test]
    fn sparse_paths_do_not_take_the_sort_key_budget() {
        let rows = 1024;
        let sparse: ArrayRef =
            Arc::new(BooleanArray::from_iter((0..rows).map(|row| (row % 16 == 0).then_some(true))));
        let mut columns: Vec<Column> = (0..8)
            .map(|i| column(&format!("sparse{i}"), ScalarType::Bool, Arc::clone(&sparse)))
            .collect();
        let dense = strings((0..rows).map(|row| Some(format!("value-{}", row % 8))));
        columns.push(column("dense", ScalarType::Str, dense));
        assert_eq!(names(&columns, &choose(rows, &columns)), ["dense"]);
    }

    #[test]
    fn leaves_out_unique_float_and_plain_string_columns() {
        let rows = 4096;
        let unique: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4096));
        let floats: ArrayRef =
            Arc::new(arrow_array::Float64Array::from_iter_values((0..rows).map(|_| 1.0)));
        let plain = strings((0..rows).map(|row| Some(format!("unique-{row}"))));
        let columns = vec![
            column("f", ScalarType::Float, floats),
            column("i", ScalarType::Int, unique),
            column("s", ScalarType::Str, plain),
        ];
        assert!(columns[2].array.as_dictionary_opt::<Int32Type>().is_none());
        assert!(choose(rows, &columns).is_empty());
        let (sorted, order) = sort(rows, columns.clone()).unwrap();
        assert_eq!(order, Order::default());
        assert!(sorted.iter().zip(&columns).all(|(a, b)| a.array.to_data() == b.array.to_data()));
    }

    #[test]
    fn empty_segment_has_no_key() {
        let segment = Segment::build::<&str>(&[], 1, InvalidLines::Reject).unwrap().segment;
        assert_eq!(segment.order(), &Order::default());
    }

    #[test]
    fn sealed_rows_sort_into_runs_in_arrival_order() {
        let lines: Vec<String> = (0..64)
            .map(|row| {
                format!(r#"{{"k":"{}","n":{row},"b":{}}}"#, ["x", "y"][row % 2], row % 3 == 0)
            })
            .collect();
        let segment = Segment::build(&lines, 1, InvalidLines::Reject).unwrap().segment;
        let key: Vec<&str> =
            segment.order().key().iter().map(|(path, _)| path[0].as_str()).collect();
        assert_eq!(key, ["b", "k"]);
        let n = segment.column(&["n".into()], ScalarType::Int).unwrap().as_primitive::<Int64Type>();
        let mut expected = Vec::new();
        for flag in [false, true] {
            for k in 0..2 {
                expected.extend((0..64).filter(|row| (row % 3 == 0) == flag && row % 2 == k));
            }
        }
        assert_eq!(n.values().to_vec(), expected);
        assert_eq!(segment.order().ends(), [21, 42, 53, 64]);
    }

    #[test]
    fn slices_runs_to_a_range() {
        let order =
            Order::new(vec![(vec!["k".into()], ScalarType::Str)], vec![3, 10, 12], 12).unwrap();
        assert_eq!(order.slice(&(2..11)).ends(), [1, 8, 9]);
        assert_eq!(order.slice(&(3..10)).ends(), [7]);
        assert_eq!(order.slice(&(5..5)), Order::default());
        let runs: Vec<_> = runs_within(order.ends(), &(0..12)).collect();
        assert_eq!(runs, [0..3, 3..10, 10..12]);
        assert!(Order::new(vec![], vec![4], 4).is_none());
        assert!(Order::new(order.key.clone(), vec![3, 3, 12], 12).is_none());
        assert!(Order::new(order.key.clone(), vec![3, 11], 12).is_none());
    }
}
