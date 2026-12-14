//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL tables on the replicated store: a statement reads a linearizable
//! snapshot of the range holding every SQL key and commits through the same
//! path as the Txn RPC, so admission, limits, routing and dedup apply.

use std::ops::Bound;

use basisdb_mvcc::{CompareResult, KeyRange, KeyValue, Op, Page, Target, Txn, Version};
use basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::compare::TargetUnion;
use basisdb_proto::generated::basisdb::kv::v1::{
    Compare as WireCompare, DeleteRangeOp, Op as WireOp, PutOp, TxnRequest, compare,
};
use basisdb_sql::kv::{Kv, KvError, Pinned, Snapshot, keys};
use basisdb_storage::{EnginePin, Snapshot as Read};
use connectrpc::{ConnectError, ErrorCode};
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::read_store::ReadStore;
use crate::service::KvApi;

impl Kv for KvApi {
    async fn snapshot(&self) -> Result<Pinned, KvError> {
        let range = self.ranges.for_span(&keys::all()).map_err(|e| internal(&e))?;
        range.runtime.read_index().await.map_err(|e| KvError::Unavailable(e.to_string()))?;
        let state = range.state.read().await;
        let store = state.read_store();
        let at = store.applied();
        match store {
            ReadStore::Memory(store) => {
                Ok(Box::new(store.pin_shared(at).map_err(|e| KvError::Internal(e.to_string()))?))
            }
            ReadStore::Runs(reader) => {
                Ok(Box::new(RunSnapshot(reader.pin(at).map_err(|e| read_error(&e))?)))
            }
        }
    }

    async fn commit(&self, txn: Txn) -> Result<bool, KvError> {
        let request = request_of(&txn)?;
        let response = self.txn_apply(request).await.map_err(|e| commit_error(&e))?;
        Ok(response.succeeded)
    }
}

// Pinning takes a view without I/O. Reads below run after the state guard drops.
struct RunSnapshot(EnginePin);

impl Snapshot for RunSnapshot {
    fn version(&self) -> Version {
        self.0.version()
    }

    fn get(&self, key: &[u8]) -> Result<Option<KeyValue>, KvError> {
        read_run(Read::get(&self.0, key))
    }

    fn scan(&self, keys: &KeyRange, limit: usize) -> Result<Page, KvError> {
        read_run(Read::scan(&self.0, keys, limit))
    }
}

// The interpreter pulls synchronous pages. Hand the worker's other tasks
// to the scheduler before waiting on a page from the asynchronous engine.
fn read_run<T>(
    read: impl Future<Output = Result<T, basisdb_storage::Error>>,
) -> Result<T, KvError> {
    let runtime = Handle::try_current()
        .map_err(|_| KvError::Unavailable("SQL sorted-run reads require a runtime".into()))?;
    if runtime.runtime_flavor() != RuntimeFlavor::MultiThread {
        return Err(KvError::Unavailable(
            "SQL sorted-run reads require a multithread runtime".into(),
        ));
    }
    tokio::task::block_in_place(|| runtime.block_on(read)).map_err(|e| read_error(&e))
}

fn read_error(error: &basisdb_storage::Error) -> KvError {
    tracing::error!(%error, "SQL sorted-run read failed");
    KvError::Internal("SQL sorted-run read failed".into())
}

/// The Txn RPC request that runs `txn`. SQL writes only put typed values,
/// delete ranges, and compare revisions.
pub(crate) fn request_of(txn: &Txn) -> Result<TxnRequest, KvError> {
    if !txn.failure.is_empty() {
        return Err(KvError::Internal("a SQL transaction has no failure branch".into()));
    }
    let compare = txn.compares.iter().map(compare_of).collect::<Result<_, _>>()?;
    let success = txn.success.iter().map(op_of).collect::<Result<_, _>>()?;
    Ok(TxnRequest { compare, success, ..Default::default() })
}

fn compare_of(compare: &basisdb_mvcc::Compare) -> Result<WireCompare, KvError> {
    let (target, target_union) = match compare.target {
        Target::Create(revision) => {
            (compare::Target::TARGET_CREATE, TargetUnion::CreateRevision(revision))
        }
        Target::Mod(revision) => (compare::Target::TARGET_MOD, TargetUnion::ModRevision(revision)),
        Target::Version(version) => {
            (compare::Target::TARGET_VERSION, TargetUnion::Version(version))
        }
        Target::Value(_) | Target::Field { .. } => {
            return Err(KvError::Internal("SQL never compares values".into()));
        }
    };
    let result = match compare.result {
        CompareResult::Equal => compare::Result::RESULT_EQUAL,
        CompareResult::NotEqual => compare::Result::RESULT_NOT_EQUAL,
        CompareResult::Greater => compare::Result::RESULT_GREATER,
        CompareResult::Less => compare::Result::RESULT_LESS,
    };
    let (key, range_end) = wire_range(&compare.keys)?;
    Ok(WireCompare {
        result: result.into(),
        target: target.into(),
        key,
        range_end,
        target_union: Some(target_union),
        ..Default::default()
    })
}

fn op_of(op: &Op) -> Result<WireOp, KvError> {
    match op {
        Op::Put { key, value } => {
            let typed_value = Some(crate::value::wire_value(value.clone()));
            let put =
                PutOp { key: key.clone(), typed_value: typed_value.into(), ..Default::default() };
            Ok(WireOp { request: put.into(), ..Default::default() })
        }
        Op::DeleteRange { keys } => {
            let (key, range_end) = wire_range(keys)?;
            let delete = DeleteRangeOp { key, range_end, ..Default::default() };
            Ok(WireOp { request: delete.into(), ..Default::default() })
        }
        Op::Atomic { .. }
        | Op::Range { .. }
        | Op::CounterAdd { .. }
        | Op::PutRef { .. }
        | Op::JsonUpdate { .. }
        | Op::PutRefPatched { .. } => Err(KvError::Internal(format!("SQL never writes {op:?}"))),
    }
}

/// The etcd form of a key range: one key has an empty end, else the end is
/// exclusive.
fn wire_range(keys: &KeyRange) -> Result<(Vec<u8>, Vec<u8>), KvError> {
    match keys {
        (Bound::Included(key), Bound::Included(last)) if key == last => {
            Ok((key.clone(), Vec::new()))
        }
        (Bound::Included(start), Bound::Excluded(end)) => Ok((start.clone(), end.clone())),
        other => Err(KvError::Internal(format!("SQL never names the key range {other:?}"))),
    }
}

/// A refusal before the entry is appended wrote nothing. After the append a
/// timeout, a lost leadership or a superseded entry may still commit, and an
/// aborted proposal cannot say which side of the append it failed on.
fn commit_error(error: &ConnectError) -> KvError {
    match error.code {
        ErrorCode::InvalidArgument => KvError::Limit(error.to_string()),
        ErrorCode::FailedPrecondition | ErrorCode::ResourceExhausted => {
            KvError::Unavailable(error.to_string())
        }
        _ => KvError::Ambiguous(error.to_string()),
    }
}

fn internal(error: &ConnectError) -> KvError {
    KvError::Internal(error.to_string())
}
