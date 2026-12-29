//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A linearizable snapshot and a single native write batch cover the same
//! SQL range. The public KV wire format is independent of this internal API.

use basisdb_mvcc::{KeyRange, KeyValue, Page, Version, VersionError};
use basisdb_sql::kv::{Kv, KvError, Pinned, Snapshot, WriteBatch, keys};
use basisdb_storage::{EnginePin, Snapshot as Read};
use connectrpc::{ConnectError, ErrorCode};
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::command::{KvApplyResult, KvCommand};
use crate::read_store::ReadStore;
use crate::service::{KvApi, admit_puts};
use crate::txn::TxnCommand;

impl KvCommand {
    pub(crate) fn sql_write(batch: WriteBatch) -> Self {
        Self::Txn { client_id: 0, sequence: 0, txn: TxnCommand::write(batch.into_txn()) }
    }
}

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

    async fn commit(&self, batch: WriteBatch) -> Result<bool, KvError> {
        let range = self.ranges.for_span(&keys::all()).map_err(|e| internal(&e))?;
        admit_puts(range, batch.put_bytes()).await.map_err(|e| commit_error(&e))?;
        let command = KvCommand::sql_write(batch);
        match range.runtime.propose(command).await.map_err(|e| commit_error(&e))? {
            KvApplyResult::Txn(response) => Ok(response.succeeded),
            _ => Err(KvError::Internal("SQL transaction result mismatch".into())),
        }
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

/// A refusal before the entry is appended wrote nothing. After the append a
/// timeout, a lost leadership or a superseded entry may still commit, and an
/// aborted proposal cannot say which side of the append it failed on.
fn commit_error(error: &ConnectError) -> KvError {
    // A history refusal at apply is conclusive even after the append.
    if let Some(history) =
        error.source_arc().and_then(|e| e.downcast_ref::<VersionError>().copied())
    {
        return KvError::History(history);
    }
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
