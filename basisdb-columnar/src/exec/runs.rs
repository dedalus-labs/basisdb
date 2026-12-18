//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Aggregating a sorted segment a run at a time.
//!
//! The run table holds one value for every sort key column in each run.
//! Equality and membership predicates over those columns select whole runs.
//! Grouping by key columns builds one group key per passing run. A
//! `count(*)` adds the run's length, and the other aggregates read the
//! passing rows. Each morsel uses only the part of a run that overlaps it.

use std::hash::BuildHasher;
use std::ops::Range;

use ahash::RandomState;
use arrow_arith::aggregate::{max, min};
use arrow_array::{Array, Int64Array};
use arrow_schema::ArrowError;

use super::bind::{Bound, Want, bind, int};
use super::group::{Acc, KeyPart, Reader};
use super::table::{GroupTable, KeyRef, encode, key_hasher};
use super::{SegmentPlan, input, new_states, selected};
use crate::ipc::Scan;
use crate::plan::{Agg, Expr, Plan, Scalar};
use crate::scalar::MICROS_PER_HOUR;
use crate::segment::{ScalarType, Segment};
use crate::sort::runs_within;

const HOURS: usize = 24;

/// The runs of one segment that pass a plan's filter.
pub(super) struct Runs {
    /// The passing runs' rows, ascending.
    passing: Vec<Range<usize>>,
    // Row in the compact key batch for each passing interval.
    key_rows: Vec<usize>,
    /// Each passing run's encoded group key, when every group expression
    /// has one value per run.
    keys: Option<(Vec<u8>, Vec<KeyRef>)>,
    /// An hour expression in an otherwise run-constant COUNT(*) group key.
    hour: Option<usize>,
}

impl Runs {
    /// The passing runs of `segment` under `plan`, or `None` when the
    /// segment is unsorted or the filter may differ within a run.
    pub(super) fn bind(plan: &Plan, segment: &Segment) -> Option<Self> {
        let ends = segment.order().ends();
        let firsts = segment.run_keys()?;
        if !plan.filter.iter().all(|filter| run_filter(filter, segment)) {
            return None;
        }
        let grouped = plan
            .group_by
            .iter()
            .all(|expr| matches!(expr, Expr::Path(path) if run_path(path, segment)));
        let hour = hour_group(plan, segment);
        if plan.filter.is_none() && !grouped && hour.is_none() {
            return None;
        }
        Self::from_keys(plan, firsts, ends, grouped, hour)
    }

    fn from_keys(
        plan: &Plan,
        firsts: &Segment,
        ends: &[u32],
        grouped: bool,
        hour: Option<usize>,
    ) -> Option<Self> {
        let rows = ends.last().copied()? as usize;
        let runs: Vec<Range<usize>> = runs_within(ends, &(0..rows)).collect();
        let all = 0..runs.len();
        let filter =
            plan.filter.as_ref().map(|filter| bind(filter, firsts, Want::Type(ScalarType::Bool)));
        let passing = selected(filter.as_ref(), &all).ok()?;
        let keys = if grouped {
            let readers: Vec<Reader<'_>> = plan
                .group_by
                .iter()
                .map(|expr| Reader::new(&bind(expr, firsts, Want::Any), &all))
                .collect::<Result<_, _>>()
                .ok()?;
            let hasher = key_hasher();
            let mut arena = Vec::new();
            let mut keys = Vec::with_capacity(passing.len());
            for &run in &passing {
                let start = arena.len();
                for reader in &readers {
                    encode(reader.part(run), &mut arena);
                }
                let hash = hasher.hash_one(&arena[start..]);
                keys.push(KeyRef::new(hash, start, arena.len() - start));
            }
            Some((arena, keys))
        } else {
            None
        };
        let key_rows = passing;
        let passing = key_rows.iter().map(|&run| runs[run].clone()).collect();
        Some(Self { passing, key_rows, keys, hour })
    }

    /// The passing runs that overlap `rows`, by index, cut to the range.
    fn within(&self, rows: &Range<usize>) -> impl Iterator<Item = (usize, Range<usize>)> + '_ {
        let first = self.passing.partition_point(|run| run.end <= rows.start);
        let (start, end) = (rows.start, rows.end);
        self.passing[first..]
            .iter()
            .enumerate()
            .map(move |(index, run)| (first + index, run.start.max(start)..run.end.min(end)))
            .take_while(|(_, run)| run.start < run.end)
    }

    /// The selected rows of `rows`, counted from its start.
    pub(super) fn selected(&self, rows: &Range<usize>) -> impl Iterator<Item = usize> + '_ {
        let start = rows.start;
        self.within(rows).flat_map(move |(_, run)| run.start - start..run.end - start)
    }

    pub(super) fn hour(&self) -> Option<usize> {
        self.hour
    }

    pub(super) fn grouped(&self) -> bool {
        self.keys.is_some()
    }
}

/// Select whole runs only if every referenced filter column is a key.
pub(super) fn matching(
    plan: &Plan,
    file: &crate::store::SegmentFile,
    index: usize,
) -> Result<Option<Vec<usize>>, super::ExecError> {
    let mut paths = Vec::new();
    if let Some(expr) = &plan.filter {
        expr.collect_paths(&mut paths);
    }
    if file.order().key().is_empty()
        || file.fields().iter().any(|(p, t)| paths.contains(p) && !file.order().contains(p, *t))
    {
        return Ok(None);
    }
    let order = file.batch_order(index);
    let keys = file.read_part(index, Scan::Keys(order.ends()))?;
    let filter = plan.filter.as_ref().map(|e| bind(e, &keys, Want::Type(ScalarType::Bool)));
    Ok(Some(selected(filter.as_ref(), &(0..keys.rows()))?))
}

/// A compact scan binds filters and group paths against the key batch,
/// and varying expressions against the payload batch. Fall back to a normal
/// scan when any path needs both representations.
pub(super) fn compact(
    plan: &Plan,
    file: &crate::store::SegmentFile,
    index: usize,
    hasher: &RandomState,
) -> Result<Option<super::Partitioned>, super::ExecError> {
    let order = file.order();
    if order.key().is_empty() {
        return Ok(None);
    }
    let mut key_paths = Vec::new();
    let mut inputs = Vec::new();
    if let Some(filter) = &plan.filter {
        filter.collect_paths(&mut key_paths);
    }
    let mut hour = None;
    for (i, expr) in plan.group_by.iter().enumerate() {
        match expr {
            Expr::Path(_) => expr.collect_paths(&mut key_paths),
            Expr::HourOfMicros(_) if hour.is_none() && plan.aggs.as_slice() == [Agg::CountStar] => {
                hour = Some(i);
                expr.collect_paths(&mut inputs);
            }
            _ => return Ok(None),
        }
    }
    for agg in &plan.aggs {
        match agg {
            Agg::CountStar => {}
            Agg::Min(e) | Agg::Max(e) | Agg::CountDistinct(e) => e.collect_paths(&mut inputs),
        }
    }
    if file.fields().iter().any(|(path, ty)| {
        if order.contains(path, *ty) { inputs.contains(path) } else { key_paths.contains(path) }
    }) {
        return Ok(None);
    }
    let order = file.batch_order(index);
    let keys = file.read_part(index, Scan::Keys(order.ends()))?;
    let Some(runs) = Runs::from_keys(plan, &keys, order.ends(), hour.is_none(), hour) else {
        return Ok(None);
    };
    if runs.passing.is_empty() {
        return Ok(Some(super::Partitioned {
            arena: Vec::new(),
            keys: Vec::new(),
            states: Vec::new(),
            bounds: vec![0; super::PARTITIONS + 1],
        }));
    }
    let payload = file.read_part(index, Scan::Payload)?;
    let mut bound = SegmentPlan::bind(plan, &payload);
    for (i, expr) in plan.group_by.iter().enumerate() {
        if Some(i) != hour {
            bound.group_by[i] = bind(expr, &keys, Want::Any);
            bound.dictionaries[i] = super::string_dictionary(&bound.group_by[i]);
        }
    }
    let rows = 0..payload.rows();
    let (table, states) = match hour {
        Some(i) => bound.count_by_hour(&runs, i, &rows, Some(keys.rows()))?,
        None => bound.run_by_runs(&runs, &rows, hasher)?,
    };
    Ok(Some(bound.partition(&table, states)))
}

/// COUNT(*) with one varying hour can use a fixed-size histogram per run.
fn hour_group(plan: &Plan, segment: &Segment) -> Option<usize> {
    if plan.aggs.as_slice() != [Agg::CountStar] {
        return None;
    }
    let mut hour = None;
    for (index, expr) in plan.group_by.iter().enumerate() {
        match expr {
            Expr::HourOfMicros(_) if hour.is_none() => hour = Some(index),
            Expr::Path(path) if run_path(path, segment) => {}
            _ => return None,
        }
    }
    hour
}

/// A path can use the run table when each of its scalar columns is in the
/// sort key. Missing paths have the same null value in every row.
fn run_path(path: &[String], segment: &Segment) -> bool {
    segment
        .columns()
        .iter()
        .filter(|column| column.ty != ScalarType::Json && column.path == path)
        .all(|column| segment.order().contains(path, column.ty))
}

fn run_filter(expr: &Expr, segment: &Segment) -> bool {
    let operand = |expr: &Expr| match expr {
        Expr::Path(path) => run_path(path, segment),
        Expr::Lit(_) => true,
        _ => false,
    };
    match expr {
        Expr::Eq(left, right) => operand(left) && operand(right),
        Expr::In(value, items) => {
            matches!(value.as_ref(), Expr::Path(path) if
                run_path(path, segment) && segment.order().contains(path, ScalarType::Str))
                && items.iter().all(|item| matches!(item, Scalar::Str(_) | Scalar::Null))
        }
        Expr::And(terms) => terms.iter().all(|term| run_filter(term, segment)),
        Expr::Lit(_) | Expr::Path(_) | Expr::CastInt(_) | Expr::HourOfMicros(_) => false,
    }
}

/// A short run can share one wall-clock hour even when its timestamps
/// arrive out of order. Null timestamps occupy their own bucket.
fn hour_counts(timestamps: &Int64Array) -> [i64; HOURS + 1] {
    let mut counts = [0; HOURS + 1];
    let nulls = timestamps.null_count();
    counts[HOURS] = i64::try_from(nulls).unwrap_or(i64::MAX);
    if nulls == timestamps.len() {
        return counts;
    }
    if let Some((lo, hi)) = min(timestamps).zip(max(timestamps))
        && lo.div_euclid(MICROS_PER_HOUR) == hi.div_euclid(MICROS_PER_HOUR)
    {
        let bucket = usize::try_from(crate::scalar::hour(lo)).unwrap_or(0);
        counts[bucket] = i64::try_from(timestamps.len() - nulls).unwrap_or(i64::MAX);
        return counts;
    }
    for value in timestamps.iter().flatten() {
        let bucket = usize::try_from(crate::scalar::hour(value)).unwrap_or(0);
        counts[bucket] += 1;
    }
    counts
}

impl SegmentPlan<'_> {
    /// Counts rows by UTC hour within each passing run. This hashes the
    /// populated hour groups after counting, rather than hashing each row.
    pub(super) fn count_by_hour(
        &self,
        runs: &Runs,
        hour: usize,
        rows: &Range<usize>,
        compact_rows: Option<usize>,
    ) -> Result<(GroupTable, Vec<Acc>), ArrowError> {
        let Bound::HourOfMicros(timestamps) = &self.group_by[hour] else {
            unreachable!("the chosen group expression computes an hour");
        };
        let mut table = GroupTable::default();
        let mut counts = Vec::new();
        let mut passing = runs.within(rows).peekable();
        if passing.peek().is_none() {
            return Ok((table, Vec::new()));
        }
        let key_range = compact_rows.map_or_else(|| rows.clone(), |n| 0..n);
        let readers =
            self.group_by
                .iter()
                .enumerate()
                .map(|(index, expression)| {
                    if index == hour {
                        Ok(Reader::Null)
                    } else {
                        Reader::new(expression, &key_range)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
        let hasher = key_hasher();
        let mut key = Vec::new();
        for (run_index, run) in passing {
            let key_row = if compact_rows.is_some() {
                runs.key_rows[run_index]
            } else {
                run.start - rows.start
            };
            let histogram = hour_counts(&int(timestamps, &run)?);
            let parts = (0..24).map(KeyPart::Int).chain(std::iter::once(KeyPart::Null));
            for (part, count) in parts.zip(histogram).filter(|&(_, n)| n != 0) {
                key.clear();
                for (index, reader) in readers.iter().enumerate() {
                    let value = if index == hour { part } else { reader.part(key_row) };
                    encode(value, &mut key);
                }
                let (group, created) = table.entry(&key, hasher.hash_one(key.as_slice()));
                if created {
                    counts.push(0);
                }
                counts[group] += count;
            }
        }
        Ok((table, counts.into_iter().map(Acc::Count).collect()))
    }

    /// Groups a morsel a run at a time: one key per passing run, and the
    /// run's rows read only for aggregates other than `count(*)`.
    pub(super) fn run_by_runs(
        &self,
        runs: &Runs,
        rows: &Range<usize>,
        hasher: &RandomState,
    ) -> Result<(GroupTable, Vec<Acc>), ArrowError> {
        let mut table = GroupTable::default();
        let mut states: Vec<Acc> = Vec::new();
        let Some((arena, keys)) = &runs.keys else { return Ok((table, states)) };
        let empty = new_states(self.plan);
        let aggs = self.aggs.len();
        for (index, run) in runs.within(rows) {
            let key = keys[index];
            let (group, created) = table.entry(key.bytes(arena), key.hash);
            if created {
                states.extend_from_slice(&empty);
            }
            let group_states = &mut states[group * aggs..(group + 1) * aggs];
            for (state, agg) in group_states.iter_mut().zip(&self.aggs) {
                let value = input(agg, &run)?;
                state.add_rows(&value, 0..run.len(), hasher);
            }
        }
        Ok((table, states))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a failed operation fails the test")]
    use super::*;
    use crate::jsonbench::jsonbench_plans;
    use crate::segment::InvalidLines;

    fn segment() -> Segment {
        let lines: Vec<String> = (0..4096)
            .map(|row| {
                format!(
                    r#"{{"kind":"{}","commit":{{"operation":"{}","collection":"c{}"}},"did":"d{row}","time_us":{row}}}"#,
                    ["commit", "identity"][row % 2],
                    ["create", "delete"][row % 3 % 2],
                    row % 5,
                )
            })
            .collect();
        Segment::build(&lines, 1, InvalidLines::Reject).unwrap().segment
    }

    #[test]
    fn reads_runs_only_when_the_filter_and_keys_have_one_value_per_run() {
        let segment = segment();
        assert_eq!(segment.order().key().len(), 3);
        let plans = jsonbench_plans();
        let runs = |plan: &Plan| Runs::bind(plan, &segment).map(|runs| runs.grouped());
        assert_eq!(runs(&plans[0]), Some(true), "q1 groups by a key column");
        assert_eq!(runs(&plans[1]), Some(true), "q2 filters and groups by key columns");
        assert_eq!(runs(&plans[2]), Some(false), "q3 groups by an hour as well");
        assert_eq!(Runs::bind(&plans[2], &segment).and_then(|runs| runs.hour()), Some(1));
        assert_eq!(runs(&plans[3]), Some(false), "q4 groups by did");
        let by_did = Plan {
            filter: Some(Expr::Eq(
                Box::new(Expr::Path(vec!["did".into()])),
                Box::new(Expr::Lit(Scalar::Str("d1".into()))),
            )),
            ..plans[0].clone()
        };
        assert_eq!(runs(&by_did), None, "did is not a key column");
        let unsorted = Segment::from_columns(segment.rows(), segment.columns().to_vec());
        assert!(Runs::bind(&plans[0], &unsorted).is_none());
    }

    #[test]
    fn cuts_passing_runs_to_a_morsel() {
        let segment = segment();
        let runs = Runs::bind(&jsonbench_plans()[1], &segment).unwrap();
        let rows = 1000..3000;
        let selected: Vec<_> = runs.selected(&rows).collect();
        assert!(!selected.is_empty() && selected.len() < rows.len());
        assert!(selected.iter().all(|&row| row < rows.len()));
        assert!(selected.windows(2).all(|pair| pair[0] < pair[1]));
    }
}
