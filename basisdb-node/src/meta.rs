//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bootstrap and refresh the directory from its own Raft group.

use std::ops::Bound::{Excluded, Included};
use std::time::Duration;

use basisdb_mvcc::{Compare, CompareResult, Op, Target, Txn, Value};
use basisdb_storage::Snapshot;
use connectrpc::{ConnectError, ErrorCode};
use tokio::time::{self, MissedTickBehavior};

use crate::command::{KvApplyResult, KvCommand, storage_error};
use crate::directory::{Descriptor, Directory, META_PREFIX, descriptor_key};
use crate::range::{META_RANGE, RangeId, Ranges};
use crate::topology::{MergeDecision, MergeId, MergePair, Split};
use crate::txn::{Report, TxnCommand};

fn bootstrap(initial: &Directory) -> Result<KvCommand, ConnectError> {
    let success = initial
        .descriptors()
        .map(|descriptor| {
            let key = descriptor_key(descriptor.span.end.as_deref());
            let value = postcard::to_stdvec(descriptor)
                .map_err(|error| ConnectError::internal(format!("encoding descriptor: {error}")))?;
            Ok(Op::Put { key, value: Value::Bytes(value) })
        })
        .collect::<Result<Vec<_>, ConnectError>>()?;
    // The unbounded descriptor exists in every valid layout, so bootstrap
    // proposals from different leaders still contend on one fixed key.
    let last = descriptor_key(None);
    let absent = Compare {
        keys: (Included(last.clone()), Included(last)),
        target: Target::Create(0),
        result: CompareResult::Equal,
    };
    Ok(write(vec![absent], success))
}

fn write(compares: Vec<Compare>, success: Vec<Op>) -> KvCommand {
    let reports = vec![Report::default(); success.len()];
    KvCommand::Txn {
        client_id: 0,
        sequence: 0,
        txn: TxnCommand {
            txn: Txn { compares, success, failure: Vec::new() },
            success: reports,
            failure: Vec::new(),
        },
    }
}

const NEXT_RANGE: &[u8] = b"topology/next-range";

fn split_key(id: RangeId) -> Vec<u8> {
    [b"topology/split/".as_slice(), &id.0.to_be_bytes()].concat()
}

fn compare_key(key: &[u8], target: Target) -> Compare {
    Compare {
        keys: (Included(key.to_vec()), Included(key.to_vec())),
        target,
        result: CompareResult::Equal,
    }
}

pub(crate) async fn split_intent(
    ranges: &Ranges,
    id: RangeId,
) -> Result<Option<Split>, ConnectError> {
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let Some(entry) = pin.get(&split_key(id)).await.map_err(storage_error)? else {
        return Ok(None);
    };
    let Value::Bytes(bytes) = entry.record.value else {
        return Err(ConnectError::internal("split intent is not bytes"));
    };
    postcard::from_bytes(&bytes)
        .map(Some)
        .map_err(|error| ConnectError::internal(format!("decoding split intent: {error}")))
}

pub(crate) async fn schedule_split(
    ranges: &Ranges,
    previous: Descriptor,
    at: Vec<u8>,
) -> Result<RangeId, ConnectError> {
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let key = split_key(previous.id);
    let intent = match pin.get(&key).await.map_err(storage_error)? {
        Some(entry) => {
            let Value::Bytes(bytes) = entry.record.value else {
                return Err(ConnectError::internal("split intent is not bytes"));
            };
            let existing: Split = postcard::from_bytes(&bytes).map_err(|error| {
                ConnectError::internal(format!("decoding split intent: {error}"))
            })?;
            if existing.previous == previous {
                if existing.at != at {
                    return Err(ConnectError::aborted("another split is pending"));
                }
                return Ok(existing.child);
            }
            Target::Mod(entry.mod_revision)
        }
        None => Target::Create(0),
    };
    let end_key = descriptor_key(previous.span.end.as_deref());
    let current = pin
        .get(&end_key)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| ConnectError::aborted("split descriptor disappeared"))?;
    if decode_descriptor(&current.key, current.record.value)? != previous {
        return Err(ConnectError::aborted("split descriptor changed"));
    }
    let (last, counter) = match pin.get(NEXT_RANGE).await.map_err(storage_error)? {
        Some(entry) => {
            let Value::Bytes(bytes) = entry.record.value else {
                return Err(ConnectError::internal("range ID counter is not bytes"));
            };
            let bytes = bytes
                .as_slice()
                .try_into()
                .map_err(|_| ConnectError::internal("range ID counter has the wrong length"))?;
            (u64::from_be_bytes(bytes), Target::Mod(entry.mod_revision))
        }
        None => {
            (ranges.bootstrap().descriptors().map(|d| d.id.0).max().unwrap_or(0), Target::Create(0))
        }
    };
    let next =
        last.checked_add(1).ok_or_else(|| ConnectError::out_of_range("range IDs exhausted"))?;
    let split = Split { previous, at, child: RangeId(next) };
    if split.children().is_none() {
        return Err(ConnectError::invalid_argument("split key is outside the range"));
    }
    let bytes = postcard::to_stdvec(&split)
        .map_err(|error| ConnectError::internal(format!("encoding split intent: {error}")))?;
    apply_meta(
        meta,
        write(
            vec![
                compare_key(&key, intent),
                compare_key(NEXT_RANGE, counter),
                compare_key(&end_key, Target::Mod(current.mod_revision)),
            ],
            vec![
                Op::Put { key, value: Value::Bytes(bytes) },
                Op::Put {
                    key: NEXT_RANGE.to_vec(),
                    value: Value::Bytes(next.to_be_bytes().to_vec()),
                },
            ],
        ),
    )
    .await?;
    Ok(split.child)
}

async fn apply_meta(meta: &crate::range::Range, command: KvCommand) -> Result<(), ConnectError> {
    match meta.runtime.propose(command).await? {
        KvApplyResult::Txn(response) if response.succeeded => Ok(()),
        KvApplyResult::Txn(_) => Err(ConnectError::aborted("the range directory changed")),
        _ => Err(ConnectError::internal("metadata transaction result mismatch")),
    }
}

async fn publish_split(ranges: &Ranges, split: &Split) -> Result<(), ConnectError> {
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    let (left, right) =
        split.children().ok_or_else(|| ConnectError::internal("invalid committed split"))?;
    let Some(child) = ranges.get(split.child) else { return Ok(()) };
    if child.runtime.progress().commit <= 1 {
        return Ok(());
    }
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let end = descriptor_key(split.previous.span.end.as_deref());
    let current = pin
        .get(&end)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| ConnectError::aborted("split descriptor disappeared"))?;
    let decoded = decode_descriptor(&current.key, current.record.value)?;
    if decoded == right {
        return Ok(());
    }
    if decoded != split.previous {
        return Err(ConnectError::aborted("split descriptor changed"));
    }
    let boundary = descriptor_key(left.span.end.as_deref());
    let intent = split_key(left.id);
    apply_meta(
        meta,
        write(
            vec![
                compare_key(&end, Target::Mod(current.mod_revision)),
                compare_key(&boundary, Target::Create(0)),
            ],
            vec![
                Op::Put { key: boundary, value: encode_descriptor(&left)? },
                Op::Put { key: end, value: encode_descriptor(&right)? },
                Op::DeleteRange { keys: (Included(intent.clone()), Included(intent)) },
            ],
        ),
    )
    .await
}

async fn publish_pending_splits(ranges: &Ranges) {
    for range in ranges.iter() {
        let pending = range.state.read().await.topology.split.clone();
        if let Some(split) = pending
            && let Err(error) = publish_split(ranges, &split).await
        {
            tracing::debug!(%error, range = %range.id, "split directory publication will retry");
        }
    }
}

/// Invalidate cached routes without changing which data runtime owns the keys.
/// The compare prevents concurrent callers from losing an accepted bump.
pub(crate) async fn bump_generation(
    ranges: &Ranges,
    id: RangeId,
    expected: u64,
) -> Result<u64, ConnectError> {
    if id == META_RANGE || expected == 0 {
        return Err(ConnectError::invalid_argument("a data range and its generation are required"));
    }
    let range = ranges.get(id).ok_or_else(|| ConnectError::not_found("data range not found"))?;
    if range.runtime.config().merge_split_bytes.is_some() {
        return Err(ConnectError::failed_precondition(
            "online topology owns descriptor generations",
        ));
    }
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    meta.runtime.read_index().await?;
    let key = descriptor_key(range.span.end.as_deref());
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let record = pin
        .get(&key)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| ConnectError::unavailable("range directory is not ready"))?;
    let mut descriptor = decode_descriptor(&record.key, record.record.value)?;
    if descriptor.id != id || descriptor.span != range.span {
        return Err(ConnectError::failed_precondition("local range differs from its descriptor"));
    }
    if descriptor.generation != expected {
        return Err(ConnectError::aborted("range generation changed"));
    }
    descriptor.generation = expected
        .checked_add(1)
        .ok_or_else(|| ConnectError::failed_precondition("range generation exhausted"))?;
    let compare = Compare {
        keys: (Included(key.clone()), Included(key.clone())),
        target: Target::Mod(record.mod_revision),
        result: CompareResult::Equal,
    };
    let value = postcard::to_stdvec(&descriptor)
        .map_err(|error| ConnectError::internal(format!("encoding descriptor: {error}")))?;
    match meta
        .runtime
        .propose(write(vec![compare], vec![Op::Put { key, value: Value::Bytes(value) }]))
        .await?
    {
        KvApplyResult::Txn(response) if response.succeeded => Ok(descriptor.generation),
        KvApplyResult::Txn(_) => Err(ConnectError::aborted("range generation changed")),
        _ => Err(ConnectError::internal("metadata transaction result mismatch")),
    }
}

pub(crate) fn retired_key(id: RangeId) -> Vec<u8> {
    [b"retired/".as_slice(), &id.0.to_be_bytes()].concat()
}

/// Retired ids are never reused. Resolve the old start key through the
/// current directory, including any later splits or merges.
pub(crate) async fn successor(
    ranges: &Ranges,
    id: RangeId,
) -> Result<std::sync::Arc<crate::range::Range>, ConnectError> {
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let record = pin
        .get(&retired_key(id))
        .await
        .map_err(storage_error)?
        .ok_or_else(|| ConnectError::unavailable("participant directory is changing"))?;
    let Value::Bytes(bytes) = record.record.value else {
        return Err(ConnectError::internal("invalid retired descriptor"));
    };
    let descriptor: Descriptor = postcard::from_bytes(&bytes)
        .map_err(|_| ConnectError::internal("invalid retired descriptor"))?;
    if descriptor.id != id {
        return Err(ConnectError::internal("retired range identity mismatch"));
    }
    ranges.for_key(&descriptor.span.start)
}

pub(crate) async fn merge_is_published(
    ranges: &Ranges,
    pair: &MergePair,
) -> Result<bool, ConnectError> {
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let record = pin.get(&retired_key(pair.right.id)).await.map_err(storage_error)?;
    Ok(record.is_some_and(|kv| {
        encode_descriptor(&pair.right).is_ok_and(|value| kv.record.value == value)
    }))
}

async fn publish_merge(ranges: &Ranges, id: MergeId, pair: &MergePair) -> Result<(), ConnectError> {
    let meta =
        ranges.meta().ok_or_else(|| ConnectError::unavailable("metadata range is absent"))?;
    let merged =
        pair.merged().ok_or_else(|| ConnectError::internal("invalid committed merge pair"))?;
    let store = meta.state.read().await.read_store();
    let pin = store.pin(store.applied()).map_err(storage_error)?;
    let key = retired_key(id.right);
    let record = encode_descriptor(&pair.right)?;
    if let Some(previous) = pin.get(&key).await.map_err(storage_error)? {
        if previous.record.value != record {
            return Err(ConnectError::internal("retired range has a different descriptor"));
        }
        return Ok(());
    }
    let mut compares = Vec::new();
    for expected in [&pair.left, &pair.right] {
        let key = descriptor_key(expected.span.end.as_deref());
        let current = pin
            .get(&key)
            .await
            .map_err(storage_error)?
            .ok_or_else(|| ConnectError::aborted("the range directory changed"))?;
        if decode_descriptor(&current.key, current.record.value)? != *expected {
            return Err(ConnectError::aborted("the range directory changed"));
        }
        compares.push(Compare {
            keys: (Included(key.clone()), Included(key)),
            target: Target::Mod(current.mod_revision),
            result: CompareResult::Equal,
        });
    }
    let left_key = descriptor_key(pair.left.span.end.as_deref());
    let success = vec![
        Op::DeleteRange { keys: (Included(left_key.clone()), Included(left_key)) },
        Op::Put {
            key: descriptor_key(merged.span.end.as_deref()),
            value: encode_descriptor(&merged)?,
        },
        Op::Put { key, value: record },
    ];
    match meta.runtime.propose(write(compares, success)).await? {
        KvApplyResult::Txn(response) if response.succeeded => Ok(()),
        KvApplyResult::Txn(_) => Err(ConnectError::aborted("the range directory changed")),
        _ => Err(ConnectError::internal("metadata transaction result mismatch")),
    }
}

fn encode_descriptor(descriptor: &Descriptor) -> Result<Value, ConnectError> {
    postcard::to_stdvec(descriptor)
        .map(Value::Bytes)
        .map_err(|error| ConnectError::internal(format!("encoding descriptor: {error}")))
}

async fn publish_pending_merges(ranges: &Ranges) {
    for range in ranges.iter() {
        let state = range.state.read().await;
        let Some(id) = state.topology.unpublished else { continue };
        let Some(MergeDecision::Committed { pair, .. }) = state.topology.decisions.get(&id) else {
            continue;
        };
        let pair = pair.clone();
        drop(state);
        if let Err(error) = publish_merge(ranges, id, &pair).await {
            tracing::debug!(%error, range = %range.id, "merge directory publication will retry");
        }
    }
}

fn decode_descriptor(key: &[u8], value: Value) -> Result<Descriptor, ConnectError> {
    let Value::Bytes(bytes) = value else {
        return Err(ConnectError::internal("metadata descriptor is not bytes"));
    };
    let descriptor: Descriptor = postcard::from_bytes(&bytes)
        .map_err(|error| ConnectError::internal(format!("decoding descriptor: {error}")))?;
    if key != descriptor_key(descriptor.span.end.as_deref()) {
        return Err(ConnectError::internal("descriptor key differs from its end key"));
    }
    Ok(descriptor)
}

/// Install only complete committed views. A fresh cluster waits for the
/// metadata group to commit its initial directory before it routes keys.
pub(crate) async fn run(ranges: &Ranges) -> Result<(), ConnectError> {
    let Some(meta) = ranges.meta() else { return Ok(()) };
    let mut ticks = time::interval(Duration::from_millis(100));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut installed = 0;
    loop {
        ticks.tick().await;
        let store = meta.state.read().await.read_store();
        let revision = store.applied();
        if revision == 0 {
            if meta.runtime.progress().is_leader
                && let Err(error) = meta.runtime.propose(bootstrap(ranges.bootstrap())?).await
            {
                if error.code == ErrorCode::InvalidArgument {
                    return Err(error);
                }
                tracing::debug!(%error, "metadata bootstrap will retry");
            }
            continue;
        }
        if meta.runtime.progress().is_leader {
            publish_pending_merges(ranges).await;
            publish_pending_splits(ranges).await;
        }
        if revision <= installed {
            continue;
        }
        let pin = store.pin(revision).map_err(storage_error)?;
        let page = pin
            .scan(&(Included(META_PREFIX.to_vec()), Excluded(b"meta0".to_vec())), usize::MAX)
            .await
            .map_err(storage_error)?;
        let descriptors = page
            .kvs
            .into_iter()
            .map(|entry| decode_descriptor(&entry.key, entry.record.value))
            .collect::<Result<Vec<_>, _>>()?;
        let directory = Directory::new(descriptors)
            .map_err(|error| ConnectError::internal(error.to_string()))?;
        ranges.install_directory(directory)?;
        installed = revision;
    }
}
