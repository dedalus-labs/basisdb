//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Replicated KV commands and deterministic state-machine application.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use basisdb_mvcc::{Conflict, Store, Txn, TxnOutcome, Version, VersionError};
use basisdb_proto::generated::basisdb::kv::v1::{
    CompactResponse, DeleteResponse, PutResponse, RegisterSessionResponse, TxnResponse,
};
use basisdb_storage::Engine;
use connectrpc::ConnectError;
use dedalus_raft::{Command, LogIndex};
use serde::{Deserialize, Serialize};

use crate::incarnation::{MemberId, Slot};
use crate::read_store::ReadStore;
use crate::session::SessionState;
use crate::txn::TxnCommand;
use crate::watch::Changes;

// Every replica must expire the same sessions, so the timeout is not configurable
// (§6.3: "session expiry must be deterministic").
const SESSION_TIMEOUT_MS: u64 = 10 * 60 * 1000;
const SESSION_SWEEP_INTERVAL_MS: u64 = SESSION_TIMEOUT_MS / 10;

/// One log entry: a command and the leader's wall-clock time when it was proposed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct KvEntry {
    pub(crate) at_ms: u64,
    pub(crate) command: KvCommand,
}

// A u64 varint cannot begin with eleven continuation bytes.
const FORMAT_PREFIX: [u8; 11] = [0xff; 11];
const TIME_FORMAT: u8 = 1;

pub(crate) fn stamp(command: Command, revision: Version) -> Result<Command, postcard::Error> {
    let mut stamped = FORMAT_PREFIX.to_vec();
    stamped.push(TIME_FORMAT);
    let mut stamped = postcard::to_extend(&revision, stamped)?;
    stamped.extend(command.0);
    Ok(Command(stamped))
}

pub(crate) fn split_command(bytes: &[u8]) -> Result<(Option<Version>, &[u8]), postcard::Error> {
    let Some(tagged) = bytes.strip_prefix(&FORMAT_PREFIX) else {
        return Ok((None, bytes));
    };
    let Some((&TIME_FORMAT, payload)) = tagged.split_first() else {
        return Err(postcard::Error::DeserializeBadEncoding);
    };
    let (revision, raw) = postcard::take_from_bytes::<Version>(payload)?;
    if revision == 0 || revision > crate::clock::MAX_REVISION {
        return Err(postcard::Error::DeserializeBadEncoding);
    }
    Ok((Some(revision), raw))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum KvCommand {
    RegisterSession,
    Put {
        client_id: u64,
        sequence: u64,
        namespace: String,
        key: String,
        body: Vec<u8>,
        if_match: String,
        if_none_match: bool,
    },
    Delete {
        client_id: u64,
        sequence: u64,
        namespace: String,
        key: String,
        if_match: String,
    },
    /// Route `slot` to `raft_addr`, where `member` now serves it and answers clients at `client_addr`.
    SetPeer {
        slot: Slot,
        raft_addr: SocketAddr,
        client_addr: SocketAddr,
        member: MemberId,
    },
    /// Append JSON documents, one per line, to a table.
    Ingest {
        client_id: u64,
        sequence: u64,
        table: String,
        lines: Vec<String>,
    },
    /// A versioned transaction; a nonzero `client_id` makes its retries return the first result.
    Txn {
        client_id: u64,
        sequence: u64,
        txn: TxnCommand,
    },
    /// Discard history below `below`.
    Compact {
        below: LogIndex,
    },
    /// Expire the time-ordered prefix within this range's bounds.
    ExpirePrefix {
        prefix: Vec<u8>,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        retain_ms: u64,
    },
    Close,
    Admit {
        attempt: basisdb_mvcc::admission::Attempt,
        participant: basisdb_mvcc::admission::Participant,
        part: crate::cross_range::Part,
    },
    Decide {
        attempt: basisdb_mvcc::admission::Attempt,
        decision: crate::cross_range::Decision,
    },
    RegisterScopedSession {
        range: u64,
    },
    ClaimRequest {
        client: u64,
        sequence: u64,
        attempt: basisdb_mvcc::admission::Attempt,
        replace: Option<basisdb_mvcc::admission::TransactionId>,
    },
    CompleteRequest {
        client: u64,
        sequence: u64,
        attempt: basisdb_mvcc::admission::TransactionId,
        receipt: Option<crate::cross_range::Receipt>,
    },
    Certify(basisdb_mvcc::admission::Attempt),
}

pub(crate) enum KvApplyResult {
    RegisterSession(RegisterSessionResponse),
    Put(PutResponse),
    Delete(DeleteResponse),
    SetPeer,
    Ingest { index: LogIndex, rows: usize },
    Txn(TxnResponse),
    Compact(CompactResponse),
    Expired,
    Closed,
    Admitted(basisdb_mvcc::admission::Vote),
    Decided(crate::cross_range::Decided),
    SessionRequest(crate::cross_range::RequestRecord),
    Certified,
}

/// A clone shares the store, which a snapshot image reads while the applier goes on.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct KvState {
    next_client_id: u64,
    /// Every version of every key, at the index of the entry that wrote it.
    /// A snapshot writes it after the rest of the state, version by version.
    #[serde(skip)]
    pub(crate) store: Arc<Store>,
    #[serde(skip)]
    pub(crate) runs: Option<basisdb_storage::Reader>,
    /// A received snapshot references the checkpoint by its digest.
    #[serde(skip)]
    pub(crate) snapshot_runs: Option<[u8; 32]>,
    #[serde(skip)]
    pub(crate) snapshot_hold: Option<Arc<fs_err::File>>,
    /// The index of the last applied entry. Entries that write no key leave
    /// the store's version behind it.
    pub(crate) applied: LogIndex,
    /// The latest applied timestamped command. Snapshots encode it in a
    /// separately versioned extension of the legacy state.
    #[serde(skip)]
    pub(crate) closed: Version,
    #[serde(skip)]
    pub(crate) cross: crate::cross_range::State,
    pub(crate) sessions: BTreeMap<u64, SessionState>,
    pub(crate) clock_ms: u64,
    last_sweep_ms: u64,
    pub(crate) peers: BTreeMap<Slot, SocketAddr>,
    /// The client API address of each slot, which a follower names when it refuses.
    pub(crate) clients: BTreeMap<Slot, SocketAddr>,
    /// The highest incarnation each slot has been routed to; a lower one is never admitted again.
    pub(crate) incarnations: BTreeMap<Slot, u32>,
    /// Every line ingested into each table, in log order.
    #[serde(default)]
    pub(crate) tables: BTreeMap<String, Vec<String>>,
    /// What each applied entry wrote, for watchers.
    #[serde(skip)]
    pub(crate) changes: Changes,
    /// Snapshots this node installed from a leader since it started.
    #[serde(skip)]
    pub(crate) snapshots_installed: u64,
}

impl KvState {
    pub(crate) fn read_store(&self) -> ReadStore {
        self.runs.as_ref().map_or_else(
            || ReadStore::Memory(self.store.clone()),
            |reader| ReadStore::Runs(reader.clone()),
        )
    }

    pub(crate) fn new() -> Self {
        Self { next_client_id: 1, ..Self::default() }
    }

    /// An empty state whose watch feed holds `watch_buffer` entries.
    pub(crate) fn with_feed(watch_buffer: usize) -> Self {
        Self { changes: Changes::new(watch_buffer), ..Self::new() }
    }

    /// Apply the entry at `index`, which every key it writes takes as its revision.
    #[cfg(test)]
    pub(crate) async fn apply(
        &mut self,
        index: LogIndex,
        entry: KvEntry,
    ) -> Result<KvApplyResult, ConnectError> {
        self.apply_command(index, entry, None).await
    }

    #[cfg(test)]
    pub(crate) async fn apply_command(
        &mut self,
        index: LogIndex,
        entry: KvEntry,
        engine: Option<&mut Engine>,
    ) -> Result<KvApplyResult, ConnectError> {
        self.apply_at(index, index, entry, engine).await
    }

    pub(crate) async fn apply_at(
        &mut self,
        index: LogIndex,
        revision: Version,
        entry: KvEntry,
        engine: Option<&mut Engine>,
    ) -> Result<KvApplyResult, ConnectError> {
        self.applied = self.applied.max(index);
        // Log time only moves forward, even when a new leader's clock lags the old one's.
        self.clock_ms = self.clock_ms.max(entry.at_ms);
        self.expire_sessions();
        match entry.command {
            // §6.3, Figure 6.1 RegisterClient: allocate a session in log order.
            KvCommand::RegisterSession => {
                let client_id = self.next_client_id(0)?;
                Ok(KvApplyResult::RegisterSession(RegisterSessionResponse {
                    client_id,
                    ..Default::default()
                }))
            }
            KvCommand::RegisterScopedSession { range } => {
                let client_id = self.next_client_id(range)?;
                Ok(KvApplyResult::RegisterSession(RegisterSessionResponse {
                    client_id,
                    ..Default::default()
                }))
            }
            KvCommand::Put {
                client_id,
                sequence,
                namespace,
                key,
                body,
                if_match,
                if_none_match,
            } => {
                self.apply_put(
                    revision,
                    client_id,
                    sequence,
                    &namespace,
                    &key,
                    body,
                    &if_match,
                    if_none_match,
                    engine,
                )
                .await
            }
            KvCommand::Delete { client_id, sequence, namespace, key, if_match } => {
                self.apply_delete(
                    revision, client_id, sequence, &namespace, &key, &if_match, engine,
                )
                .await
            }
            KvCommand::SetPeer { slot, raft_addr, client_addr, member } => {
                self.set_peer(slot, raft_addr, client_addr, member)
            }
            KvCommand::Ingest { client_id, sequence, table, lines } => {
                self.apply_ingest(index, client_id, sequence, table, lines)
            }
            KvCommand::Txn { client_id, sequence, txn } => {
                self.apply_txn(revision, client_id, sequence, txn, engine).await
            }
            KvCommand::Compact { below } => self.apply_compact(below, engine),
            KvCommand::ExpirePrefix { mut prefix, start, end, retain_ms } => {
                if let Some(cutoff) = self.clock_ms.checked_sub(retain_ms) {
                    prefix.extend_from_slice(&cutoff.to_be_bytes());
                    let span = basisdb_storage::Span {
                        start,
                        end: end.filter(|end| end < &prefix).or(Some(prefix)),
                    };
                    let engine = engine.ok_or_else(|| {
                        ConnectError::failed_precondition("prefix retention requires sorted runs")
                    })?;
                    if !span.is_empty() {
                        if self.closed == 0 {
                            engine.apply_range_tombstone(revision, span.clone())
                        } else {
                            engine.apply_resolved_tombstone(revision, span.clone())
                        }
                        .map_err(storage_error)?;
                        self.changes.replay_deletes(revision, span);
                    }
                }
                Ok(KvApplyResult::Expired)
            }
            KvCommand::Close => Ok(KvApplyResult::Closed),
            KvCommand::Admit { attempt, participant, part } => {
                let watermark = self.read_store().watermark();
                let writes = part.command.txn.write_ranges();
                let request = basisdb_mvcc::admission::Admission {
                    snapshot: None,
                    watermark,
                    max_lead: crate::clock::MAX_ADMISSION_LEAD,
                    part,
                    writes,
                };
                match self.cross.admitted.admit(attempt, revision, participant, request) {
                    Ok(vote) => Ok(KvApplyResult::Admitted(vote)),
                    Err(error) => {
                        self.cross
                            .admitted
                            .close(revision)
                            .map_err(|error| crate::cross_range::admission_error(&error))?;
                        Err(crate::cross_range::admission_error(&error))
                    }
                }
            }
            KvCommand::Decide { attempt, decision } => {
                self.apply_cross_decision(attempt, decision, engine).await
            }
            KvCommand::ClaimRequest { client, sequence, attempt, replace } => self
                .claim_request(client, sequence, attempt, replace)
                .map(KvApplyResult::SessionRequest),
            KvCommand::CompleteRequest { client, sequence, attempt, receipt } => self
                .complete_request(client, sequence, attempt, receipt)
                .map(KvApplyResult::SessionRequest),
            KvCommand::Certify(attempt) => self.certify(&attempt),
        }
    }

    pub(crate) async fn apply_operations(
        &self,
        index: LogIndex,
        txn: Txn,
        engine: Option<&mut Engine>,
    ) -> Result<TxnOutcome, ConnectError> {
        let events = self.changes.events();
        match (engine, self.closed != 0) {
            (Some(engine), true) => {
                engine.apply_resolved(index, txn, events).await.map_err(storage_error)
            }
            (Some(engine), false) => engine.apply(index, txn, events).await.map_err(storage_error),
            (None, true) => self
                .store
                .apply_resolved(index, txn, events)
                .map_err(|error| conflict_error(&error)),
            (None, false) => {
                self.store.apply(index, txn, events).map_err(|error| conflict_error(&error))
            }
        }
    }

    fn set_peer(
        &mut self,
        slot: Slot,
        raft_addr: SocketAddr,
        client_addr: SocketAddr,
        member: MemberId,
    ) -> Result<KvApplyResult, ConnectError> {
        if member.slot() != slot {
            return Err(ConnectError::invalid_argument(format!(
                "member {member} does not occupy slot {slot}"
            )));
        }
        let highest = self.incarnations.get(&slot).copied().unwrap_or(0);
        if member.incarnation() < highest {
            return Err(ConnectError::failed_precondition(format!(
                "member {member} is older than incarnation {highest} of slot {slot}"
            )));
        }
        self.incarnations.insert(slot, member.incarnation());
        self.peers.insert(slot, raft_addr);
        self.clients.insert(slot, client_addr);
        Ok(KvApplyResult::SetPeer)
    }

    // §6.3: expire inactive sessions by the leader's time committed in the log.
    fn expire_sessions(&mut self) {
        if self.clock_ms.saturating_sub(self.last_sweep_ms) < SESSION_SWEEP_INTERVAL_MS {
            return;
        }
        self.last_sweep_ms = self.clock_ms;
        let now = self.clock_ms;
        self.sessions.retain(|id, session| {
            now.saturating_sub(session.last_active_ms) <= SESSION_TIMEOUT_MS
                || self.cross.requests.get(id).is_some_and(|request| !request.finished)
        });
        self.cross.requests.retain(|id, _| self.sessions.contains_key(id));
    }

    fn next_client_id(&mut self, range: u64) -> Result<u64, ConnectError> {
        let client_id = if range == 0 {
            self.next_client_id
        } else {
            let range = u32::try_from(range).map_err(|_| {
                ConnectError::resource_exhausted("session range id space exhausted")
            })?;
            let sequence = u32::try_from(self.next_client_id)
                .map_err(|_| ConnectError::resource_exhausted("session id space exhausted"))?;
            u64::from(range) << 32 | u64::from(sequence)
        };
        self.next_client_id = self
            .next_client_id
            .checked_add(1)
            .ok_or_else(|| ConnectError::resource_exhausted("client id space exhausted"))?;
        self.sessions.insert(client_id, SessionState::new(self.clock_ms));
        Ok(client_id)
    }
}

pub(crate) fn version_error(error: VersionError) -> ConnectError {
    let message = match error {
        VersionError::Compacted { requested, watermark } => {
            format!("revision {requested} is compacted; the compaction watermark is {watermark}")
        }
        VersionError::Future { requested, applied } => {
            format!("revision {requested} is ahead of applied {applied}")
        }
    };
    ConnectError::out_of_range(message)
}

pub(crate) fn storage_error(error: basisdb_storage::Error) -> ConnectError {
    match error {
        basisdb_storage::Error::Version(error) => version_error(error),
        basisdb_storage::Error::Conflict(conflict) => conflict_error(&conflict),
        error => ConnectError::internal("versioned storage failed").with_source(error),
    }
}

/// A transaction the store refuses before writing anything.
pub(crate) fn conflict_error(conflict: &Conflict) -> ConnectError {
    match conflict {
        Conflict::DuplicateKey { .. }
        | Conflict::Unordered { .. }
        | Conflict::InvalidReference { .. }
        | Conflict::InvalidPatch { .. }
        | Conflict::JsonTooLarge { .. } => ConnectError::invalid_argument(conflict.to_string()),
        Conflict::NotBytes { .. }
        | Conflict::InvalidCounter { .. }
        | Conflict::InvalidJson { .. } => ConnectError::failed_precondition(conflict.to_string()),
        Conflict::JsonGuardFailed { .. } => {
            let detail = basisdb_proto::generated::basisdb::kv::v1::JsonGuardFailed::default();
            ConnectError::failed_precondition(conflict.to_string()).with_detail(
                connectrpc::ErrorDetail::from_message("basisdb.kv.v1.JsonGuardFailed", &detail),
            )
        }
        Conflict::CounterOverflow { .. } | Conflict::ReferenceOverflow { .. } => {
            ConnectError::out_of_range(conflict.to_string())
        }
        Conflict::VersionNotIncreasing { .. } => ConnectError::internal(conflict.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use basisdb_storage::EngineOptions;
    use object_store::memory::InMemory;

    use super::*;
    use crate::v1::KvName;

    #[tokio::test]
    async fn run_applies_keep_sessions_and_use_only_the_disk_engine() -> Result<()> {
        let mut engine =
            Engine::open(Arc::new(InMemory::new()), "replica".into(), EngineOptions::default())
                .await?;
        let mut state = KvState::new();
        state.runs = Some(engine.reader().clone());
        let entry = |command| KvEntry { at_ms: 0, command };
        state.apply_command(1, entry(KvCommand::RegisterSession), Some(&mut engine)).await?;
        let command = KvCommand::Put {
            client_id: 1,
            sequence: 1,
            namespace: "test".into(),
            key: "key".into(),
            body: b"value".to_vec(),
            if_match: String::new(),
            if_none_match: true,
        };
        state.apply_command(2, entry(command.clone()), Some(&mut engine)).await?;
        engine.flush(2).await?;
        let result = state.apply_command(3, entry(command), Some(&mut engine)).await?;
        assert!(matches!(result, KvApplyResult::Put(reply) if reply.generation == 2));
        assert_eq!(state.store.bytes(), 0);
        let name = KvName::new("test", "key")?;
        assert_eq!(state.record(&name).await?.unwrap().body, b"value");
        Ok(())
    }
}
