//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Top spans by a dictionary key. Each segment uses dense local ids for
//! min/max and hashes each participating string once to route it to the
//! global merge. Strings are borrowed until the final candidates are known.

use super::{ExecError, key_hasher, runs};
use crate::ipc::Scan;
use crate::output::finish;
use crate::plan::{Agg, Expr, Out, Path, Plan, Scalar, Table};
use crate::segment::ScalarType;
use crate::store::{self, SegmentFile};
use arrow_array::{
    Array, ArrayRef,
    cast::AsArray,
    types::{Int32Type, Int64Type},
};
use hashbrown::HashMap;
use rayon::prelude::*;
use std::cmp::Reverse;
use std::hash::BuildHasher;
use std::path::Path as FsPath;

const SHARDS: usize = 64;
type Interval = (i64, i64);
struct Partial {
    names: ArrayRef,
    shards: Vec<Vec<(usize, Interval)>>,
}

struct Span<'a> {
    key: &'a Path,
    value: &'a Path,
    divisor: i64,
    limit: usize,
}

impl<'a> Span<'a> {
    fn of(plan: &'a Plan) -> Option<Self> {
        let [Expr::Path(key)] = plan.group_by.as_slice() else {
            return None;
        };
        let [Agg::Max(high), Agg::Min(low)] = plan.aggs.as_slice() else {
            return None;
        };
        let [(_, Out::Group(0)), (_, Out::DivInt(diff, divisor))] = plan.output.as_slice() else {
            return None;
        };
        let Out::Sub(a, b) = diff.as_ref() else {
            return None;
        };
        if high != low || **a != Out::Agg(0) || **b != Out::Agg(1) || plan.order_by != [(1, true)] {
            return None;
        }
        let raw = if let Expr::CastInt(inner) = high { inner.as_ref() } else { high };
        let Expr::Path(value) = raw else {
            return None;
        };
        Some(Self { key, value, divisor: *divisor, limit: plan.limit? })
    }

    fn scan(&self, plan: &Plan, file: &SegmentFile) -> Result<Option<Partial>, ExecError> {
        if file.fields().iter().any(|(p, t)| {
            (p == self.key && *t != ScalarType::Str) || (p == self.value && *t != ScalarType::Int)
        }) {
            return Ok(None);
        }
        let mut slots = Vec::new();
        let mut used = Vec::new();
        let mut dict = None;
        for batch in 0..file.batches() {
            let Some(pass) = runs::matching(plan, file, batch)? else {
                return Ok(None);
            };
            if pass.is_empty() {
                continue;
            }
            let order = file.batch_order(batch);
            let payload = file.read_part(batch, Scan::Payload)?;
            let Some(d) = payload
                .column(self.key, ScalarType::Str)
                .and_then(|a| a.as_dictionary_opt::<Int32Type>())
            else {
                return Ok(None);
            };
            let Some(times) = payload.column(self.value, ScalarType::Int) else {
                return Ok(None);
            };
            let times = times.as_primitive::<Int64Type>();
            if d.keys().null_count() != 0
                || times.null_count() != 0
                || d.values().len() > crate::segment::SEGMENT_ROWS
            {
                return Ok(None);
            }
            if dict.is_none() {
                dict = Some(d.values().clone());
                slots.resize(d.values().len(), (i64::MAX, i64::MIN));
            }
            for i in pass {
                let start = if i == 0 { 0 } else { order.ends()[i - 1] as usize };
                for row in start..order.ends()[i] as usize {
                    let id = d.key(row).ok_or_else(|| {
                        arrow_schema::ArrowError::InvalidArgumentError(
                            "invalid dictionary id".into(),
                        )
                    })?;
                    let value = times.value(row);
                    let p = &mut slots[id];
                    if p.0 > p.1 {
                        used.push(id);
                    }
                    p.0 = p.0.min(value);
                    p.1 = p.1.max(value);
                }
            }
        }
        let names = dict.unwrap_or_else(|| {
            std::sync::Arc::new(arrow_array::StringArray::from(Vec::<&str>::new()))
        });
        let mut shards = vec![Vec::new(); SHARDS];
        for id in used {
            let key = names.as_string::<i32>().value(id);
            let hash = key_hasher().hash_one(key);
            shards[usize::from(hash.to_le_bytes()[0]) % SHARDS].push((id, slots[id]));
        }
        Ok(Some(Partial { names, shards }))
    }

    fn merge(&self, parts: &[Partial], i: usize) -> Vec<Vec<Scalar>> {
        let mut map = HashMap::new();
        for part in parts {
            let names = part.names.as_string::<i32>();
            for &(id, (lo, hi)) in &part.shards[i] {
                let p = map.entry(names.value(id)).or_insert((lo, hi));
                p.0 = p.0.min(lo);
                p.1 = p.1.max(hi);
            }
        }
        // Match scalar subtraction and division, including null on overflow.
        // Descending scores break ties by the ascending output key.
        let mut v: Vec<_> = map
            .into_iter()
            .map(|(k, (a, b))| {
                (Reverse(b.checked_sub(a).and_then(|x| x.checked_div(self.divisor))), k)
            })
            .collect();
        if v.len() > self.limit {
            v.select_nth_unstable(self.limit);
            v.truncate(self.limit);
        }
        v.into_iter()
            .map(|(x, k)| vec![Scalar::Str(k.to_owned()), x.0.map_or(Scalar::Null, Scalar::Int)])
            .collect()
    }
}

pub(super) fn execute(plan: &Plan, dir: &FsPath) -> Result<Option<Table>, ExecError> {
    let Some(span) = Span::of(plan) else {
        return Ok(None);
    };
    let paths = plan.paths();
    let files = store::segment_files(dir)?;
    let parts: Vec<_> = files
        .par_iter()
        .map(|path| {
            let file = SegmentFile::open(path, paths.as_deref())?;
            span.scan(plan, &file)
        })
        .collect::<Result<_, _>>()?;
    let Some(parts) = parts.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    let rows = (0..SHARDS).into_par_iter().flat_map_iter(|i| span.merge(&parts, i)).collect();
    Ok(Some(finish(plan, rows)))
}
