//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Skipping record batches for `ORDER BY min(x) LIMIT k` and
//! `ORDER BY max(x) DESC LIMIT k`.
//!
//! Any k distinct groups bound the result. Take the k-th smallest of their
//! minimums so far, the threshold: at least k groups end at or below it, so a
//! group whose every row lies above it ranks after them. A batch whose
//! selected rows all lie above the threshold can change no result group, and
//! it is skipped before its group keys are decoded. A first pass reads only
//! the filter's and the aggregate's columns and orders the batches by their
//! least selected value, so the first batches aggregated set a tight
//! threshold. The pass also proves that no selected row's input is null: a
//! group whose kept rows were all null would otherwise surface as null, which
//! sorts first. `max` descending is the mirror image.

use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::Array;
use rayon::prelude::*;

use super::{BoundAgg, ExecError, Partitioned, SegmentPlan, morsels, selected};
use crate::exec::bind::int;
use crate::exec::group::Acc;
use crate::plan::{Agg, Expr, Out, Path, Plan};
use crate::segment::ScalarType;
use crate::store::{self, SegmentFile};

/// What a plan's first order key allows: its one aggregate is a `min`
/// ascending or a `max` descending, under a limit.
pub(super) struct Bound {
    maximum: bool,
    limit: usize,
    /// The paths the filter and the aggregate's input read.
    paths: Vec<Path>,
    input: Option<Path>,
}

impl Bound {
    pub(super) fn of(plan: &Plan) -> Option<Self> {
        let limit = plan.limit.filter(|&limit| limit > 0)?;
        let &(column, descending) = plan.order_by.first()?;
        if !matches!(plan.output.get(column)?.1, Out::Agg(0)) {
            return None;
        }
        let (input, maximum) = match (plan.aggs.as_slice(), descending) {
            ([Agg::Min(input)], false) => (input, false),
            ([Agg::Max(input)], true) => (input, true),
            _ => return None,
        };
        let mut paths = Vec::new();
        plan.filter.iter().chain([input]).for_each(|expr| expr.collect_paths(&mut paths));
        let input = match input {
            Expr::CastInt(inner) => inner.as_ref(),
            e => e,
        };
        let input = if let Expr::Path(p) = input { Some(p.clone()) } else { None };
        Some(Self { maximum, limit, paths, input })
    }

    /// Whether every value from `value` on, in batch order, lies past
    /// `threshold`.
    fn beyond(&self, value: i64, threshold: i64) -> bool {
        if self.maximum { value < threshold } else { value > threshold }
    }
}

/// One batch and the extreme of its selected input values.
struct Extreme {
    file: usize,
    batch: usize,
    value: i64,
}

enum Survey {
    Null,
    Empty,
    Extreme(i64),
}

/// Aggregates the batches that can reach the result, or returns `None` when
/// a selected row's input is null and no batch may be skipped.
pub(super) fn aggregate(
    plan: &Plan,
    dir: &FsPath,
    bound: &Bound,
    hasher: &ahash::RandomState,
) -> Result<Option<Vec<Partitioned>>, ExecError> {
    let files = store::segment_files(dir)?;
    let Some(mut extremes) = survey(plan, &files, bound)? else { return Ok(None) };
    extremes.sort_unstable_by_key(|extreme| extreme.value);
    if bound.maximum {
        extremes.reverse();
    }
    let paths = plan.paths();
    // Opening a file decodes its projected dictionaries. Defer that work
    // until a worker needs a batch that can still enter the top k.
    let opened: Vec<Mutex<Option<Arc<SegmentFile>>>> =
        files.iter().map(|_| Mutex::new(None)).collect();
    let threshold = AtomicI64::new(if bound.maximum { i64::MIN } else { i64::MAX });
    let next = AtomicUsize::new(0);
    let pull = |extreme: &Extreme, partitioned: &mut Vec<Partitioned>| -> Result<(), ExecError> {
        let file = {
            let mut slot =
                opened[extreme.file].lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(file) = slot.as_ref() {
                Arc::clone(file)
            } else {
                let file = Arc::new(SegmentFile::open(&files[extreme.file], paths.as_deref())?);
                *slot = Some(Arc::clone(&file));
                file
            }
        };
        let segment = file.read(extreme.batch)?;
        let segment = SegmentPlan::bind(plan, &segment);
        for (segment, rows) in morsels(std::slice::from_ref(&segment), |plan| plan.rows) {
            let morsel = if let Some(result) = bounded(segment, &rows, bound)? {
                result
            } else {
                segment.aggregate(&rows, hasher)?
            };
            tighten(&threshold, &morsel, bound);
            partitioned.push(morsel);
        }
        Ok(())
    };
    // Establish a threshold before opening competing dictionaries for a
    // small limit. If the ranges overlap, keep the remaining work parallel.
    let mut result = Vec::new();
    if bound.limit <= 8
        && let Some(first) = extremes.first()
    {
        pull(first, &mut result)?;
        next.store(1, Ordering::Relaxed);
        if extremes.get(1).is_none_or(|e| bound.beyond(e.value, threshold.load(Ordering::Relaxed)))
        {
            return Ok(Some(result));
        }
    }
    let pulled = rayon::broadcast(|_| {
        let mut partitioned = Vec::new();
        while let Some(extreme) = extremes.get(next.fetch_add(1, Ordering::Relaxed)) {
            if bound.beyond(extreme.value, threshold.load(Ordering::Relaxed)) {
                break;
            }
            pull(extreme, &mut partitioned)?;
        }
        Ok::<_, ExecError>(partitioned)
    });
    for part in pulled {
        result.extend(part?);
    }
    Ok(Some(result))
}

/// Every batch with selected rows and the extreme of their input, or `None`
/// once a selected row's input is null.
fn survey(
    plan: &Plan,
    files: &[PathBuf],
    bound: &Bound,
) -> Result<Option<Vec<Extreme>>, ExecError> {
    let opened: Vec<SegmentFile> = files
        .par_iter()
        .map(|file| SegmentFile::open(file, Some(&bound.paths)))
        .collect::<Result<_, _>>()?;
    let batches: Vec<(usize, usize)> = opened
        .iter()
        .enumerate()
        .flat_map(|(file, opened)| (0..opened.batches()).map(move |batch| (file, batch)))
        .collect();
    let surveys: Vec<Survey> = batches
        .par_iter()
        .map(|&(file, batch)| {
            let source = &opened[file];
            if let Some(path) = &bound.input
                && source.fields().iter().all(|(p, t)| p != path || *t == ScalarType::Int)
                && let Some(stats) = source.bounds(path, batch)
                && let Some(indices) = super::runs::matching(plan, source, batch)?
            {
                let values = indices.into_iter().map(|i| stats[i]);
                let result = if bound.maximum {
                    values.map(|(_, hi)| hi).max()
                } else {
                    values.map(|(lo, _)| lo).min()
                };
                return Ok(result.map_or(Survey::Empty, Survey::Extreme));
            }
            let segment = opened[file].read(batch)?;
            extreme(&SegmentPlan::bind(plan, &segment), bound.maximum)
        })
        .collect::<Result<_, _>>()?;
    let mut extremes = Vec::new();
    for ((file, batch), survey) in batches.into_iter().zip(surveys) {
        match survey {
            Survey::Null => return Ok(None),
            Survey::Empty => {}
            Survey::Extreme(value) => extremes.push(Extreme { file, batch, value }),
        }
    }
    Ok(Some(extremes))
}

/// A group outside its batch's first k cannot win globally from that
/// batch. For equal timestamps use the same string tie break as output.
fn bounded(
    seg: &SegmentPlan<'_>,
    rows: &std::ops::Range<usize>,
    bound: &Bound,
) -> Result<Option<Partitioned>, ExecError> {
    use super::group::{KeyPart, Reader};
    use super::table::{GroupTable, encode, key_hasher};
    use std::hash::BuildHasher;
    if bound.maximum
        || bound.limit > 8
        || seg.plan.order_by != [(1, false)]
        || !matches!(seg.plan.output.as_slice(), [(_, Out::Group(0)), (_, Out::Agg(0))])
    {
        return Ok(None);
    }
    let ([key], [Some(names)], Some(runs), [BoundAgg::Min(input)]) =
        (seg.group_by.as_slice(), seg.dictionaries.as_slice(), &seg.runs, seg.aggs.as_slice())
    else {
        return Ok(None);
    };
    let Reader::Dict(dict, offset) = Reader::new(key, rows)? else {
        return Ok(None);
    };
    if dict.keys().null_count() != 0 {
        return Ok(None);
    }
    let values = int(input, rows)?;
    let mut best: Vec<(i64, &str, i32)> = Vec::with_capacity(bound.limit + 1);
    for row in runs.selected(rows) {
        let value = values.value(row);
        if best.len() == bound.limit && value > best[bound.limit - 1].0 {
            continue;
        }
        let id = dict.keys().value(row + offset);
        if let Some(j) = best.iter().position(|x| x.2 == id) {
            if best[j].0 <= value {
                continue;
            }
            best.remove(j);
        }
        best.push((value, super::group::resolve(names, id), id));
        best.sort_unstable();
        best.truncate(bound.limit);
    }
    let mut table = GroupTable::default();
    let mut states = Vec::new();
    for (value, _, id) in best {
        let mut key = Vec::new();
        encode(KeyPart::Dict(id), &mut key);
        table.entry(&key, key_hasher().hash_one(key.as_slice()));
        states.push(Acc::Min(Some(value)));
    }
    Ok(Some(seg.partition(&table, states)))
}

fn extreme(segment: &SegmentPlan<'_>, maximum: bool) -> Result<Survey, ExecError> {
    let rows = 0..segment.rows;
    let (BoundAgg::Min(input) | BoundAgg::Max(input)) = &segment.aggs[0] else {
        unreachable!("a bound plan aggregates one min or max");
    };
    let values = int(input, &rows)?;
    let mut extreme: Option<i64> = None;
    let visit = |row| {
        if values.is_null(row) {
            return None;
        }
        let value = values.value(row);
        extreme =
            Some(extreme.map_or(value, |e| if maximum { e.max(value) } else { e.min(value) }));
        Some(())
    };
    let complete = if let Some(runs) = &segment.runs {
        runs.selected(&rows).try_for_each(visit)
    } else {
        selected(segment.filter.as_ref(), &rows)?.into_iter().try_for_each(visit)
    };
    Ok(if complete.is_none() {
        Survey::Null
    } else {
        extreme.map_or(Survey::Empty, Survey::Extreme)
    })
}

/// Lowers the threshold to the k-th best value among the morsel's groups,
/// which are distinct.
fn tighten(threshold: &AtomicI64, morsel: &Partitioned, bound: &Bound) {
    let mut values: Vec<i64> = morsel
        .states
        .iter()
        .filter_map(|state| match state {
            Acc::Min(value) | Acc::Max(value) => *value,
            _ => None,
        })
        .collect();
    if values.len() < bound.limit {
        return;
    }
    if bound.maximum {
        let (_, kth, _) = values.select_nth_unstable_by(bound.limit - 1, |a, b| b.cmp(a));
        threshold.fetch_max(*kth, Ordering::Relaxed);
    } else {
        let (_, kth, _) = values.select_nth_unstable(bound.limit - 1);
        threshold.fetch_min(*kth, Ordering::Relaxed);
    }
}
