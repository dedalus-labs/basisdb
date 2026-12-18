//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Planning and resolving transactions whose operations span Raft groups.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use basisdb_mvcc::admission::{
    AdmissionError, Admissions, Attempt, Deferred, Participant, TransactionId,
};
use basisdb_mvcc::{Compare, Exported, KeyRange, Op, Store, Version};
use basisdb_storage::{Engine, Snapshot};
use buffa::Message;
use connectrpc::ConnectError;
use dedalus_raft::{LogIndex, Term};
use serde::{Deserialize, Serialize};

use crate::command::{KvApplyResult, KvCommand, KvEntry, KvState, conflict_error, storage_error};
#[cfg(test)]
use crate::range::RangeId;
use crate::range::Ranges;
use crate::txn::TxnCommand;
use crate::versioned::fragment_keys;

const MAX_PREFLIGHT_KEYS: usize = 65_536;
pub(crate) const MAX_RESULT_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Part {
    pub(crate) command: TxnCommand,
    /// Positions in the original request, in local operation order.
    pub(crate) compares: Vec<usize>,
    pub(crate) success: Vec<usize>,
    pub(crate) failure: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeferredCommand {
    pub(crate) index: LogIndex,
    pub(crate) term: Term,
    pub(crate) entry: KvEntry,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Decision {
    Commit { succeeded: bool },
    Abort,
    Refuse(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Decided {
    pub(crate) attempt: Attempt,
    pub(crate) decision: Decision,
    /// Encoded local `TxnResponse` for a committed branch.
    pub(crate) response: Vec<u8>,
    /// The original operation order survives later changes of ownership.
    pub(crate) positions: Vec<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct State {
    pub(crate) admitted: Admissions<Part>,
    pub(crate) deferred: Deferred<DeferredCommand>,
    pub(crate) decided: BTreeMap<TransactionId, Decided>,
    pub(crate) requests: BTreeMap<u64, RequestRecord>,
    pub(crate) certified: BTreeSet<TransactionId>,
    /// Retain each retired participant's own reply even when both ranges voted.
    pub(crate) inherited: BTreeMap<(u64, TransactionId), Decided>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RequestRecord {
    pub(crate) sequence: u64,
    pub(crate) attempt: Attempt,
    pub(crate) receipt: Option<Receipt>,
    pub(crate) finished: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Receipt {
    Response(Vec<u8>),
    Refused(String),
    Aborted,
}

#[cfg(test)]
pub(crate) fn participant(range: RangeId) -> Participant {
    Participant { range: range.0, generation: 1 }
}

/// Clip span operations to each owner and retain their original positions.
pub(crate) fn plan(
    ranges: &Ranges,
    transaction: &TxnCommand,
) -> Result<BTreeMap<Participant, Part>, ConnectError> {
    let mut parts = BTreeMap::<Participant, Part>::new();
    let descriptors = ranges.descriptors();
    if descriptors.is_empty() {
        return Err(ConnectError::unavailable("range directory is not ready"));
    }
    let fragments = |keys: &KeyRange| {
        let requested = basisdb_storage::Span::of(keys);
        descriptors.iter().filter_map(move |d| d.span.clip(&requested).map(|part| (d, part)))
    };
    for (index, compare) in transaction.txn.compares.iter().enumerate() {
        for (range, span) in fragments(&compare.keys) {
            let part = parts
                .entry(Participant { range: range.id.0, generation: range.generation })
                .or_default();
            let compare = Compare { keys: fragment_keys(span), ..compare.clone() };
            part.command.txn.compares.push(compare);
            part.compares.push(index);
        }
    }
    for (succeeded, ops, reports) in [
        (true, &transaction.txn.success, &transaction.success),
        (false, &transaction.txn.failure, &transaction.failure),
    ] {
        for (index, (op, report)) in ops.iter().zip(reports).enumerate() {
            let keys = op.key_range();
            let fragments = fragments(&keys);
            for (range, span) in fragments {
                let part = parts
                    .entry(Participant { range: range.id.0, generation: range.generation })
                    .or_default();
                let (ops, reports, positions) = if succeeded {
                    (&mut part.command.txn.success, &mut part.command.success, &mut part.success)
                } else {
                    (&mut part.command.txn.failure, &mut part.command.failure, &mut part.failure)
                };
                let op = fragment_op(op, fragment_keys(span), positions, &range.span)?;
                ops.push(op);
                reports.push(*report);
                positions.push(index);
            }
        }
    }
    Ok(parts)
}

fn fragment_op(
    op: &Op,
    keys: KeyRange,
    positions: &[usize],
    owner: &crate::range::Span,
) -> Result<Op, ConnectError> {
    let mut op = op.clone();
    let local = |reference: u32| {
        positions
            .iter()
            .position(|index| *index == reference as usize)
            .and_then(|index| u32::try_from(index).ok())
            .ok_or_else(|| ConnectError::invalid_argument("operation references another range"))
    };
    match &mut op {
        Op::Range { keys: span, .. } | Op::DeleteRange { keys: span } => *span = keys,
        Op::PutRef { key, .. } | Op::PutRefPatched { key, .. } => {
            let generated = (Bound::Included(key.encode(0)), Bound::Included(key.encode(u64::MAX)));
            if !owner.covers(&generated) {
                return Err(ConnectError::invalid_argument("generated key can cross range bounds"));
            }
            key.op = local(key.op)?;
            if let Op::PutRefPatched { patch, .. } = &mut op {
                patch.op = local(patch.op)?;
            }
        }
        Op::Put { .. } | Op::Atomic { .. } | Op::CounterAdd { .. } | Op::JsonUpdate { .. } => {}
    }
    Ok(op)
}

pub(crate) fn point(key: Vec<u8>) -> KeyRange {
    (Bound::Included(key.clone()), Bound::Included(key))
}

pub(crate) fn before(revision: Version, materialized: Version) -> Version {
    revision.saturating_sub(1).min(materialized)
}

pub(crate) fn admission_error(error: &AdmissionError) -> ConnectError {
    ConnectError::invalid_argument(format!("{error}"))
}

impl Part {
    fn branch(&self, succeeded: bool) -> TxnCommand {
        let mut command = TxnCommand::default();
        if succeeded {
            command.txn.success.clone_from(&self.command.txn.success);
            command.success.clone_from(&self.command.success);
        } else {
            command.txn.success.clone_from(&self.command.txn.failure);
            command.success.clone_from(&self.command.failure);
        }
        command
    }
}

impl KvState {
    pub(crate) fn drained(&self) -> bool {
        self.cross.admitted.pending_attempts().next().is_none() && self.cross.deferred.is_empty()
    }

    pub(crate) fn retire_decisions(&mut self, watermark: Version) -> Result<(), ConnectError> {
        self.cross.inherited.retain(|_, answer| answer.attempt.revision >= watermark);
        let certified = &mut self.cross.certified;
        let admitted = &mut self.cross.admitted;
        for (id, record) in self.cross.decided.extract_if(.., |id, record| {
            record.attempt.revision < watermark && certified.remove(id)
        }) {
            debug_assert_eq!(id, record.attempt.id);
            admitted.forget(&record.attempt).map_err(|error| admission_error(&error))?;
        }
        Ok(())
    }

    pub(crate) fn certify(&mut self, attempt: &Attempt) -> Result<KvApplyResult, ConnectError> {
        if self.cross.decided.get(&attempt.id).is_some_and(|entry| entry.attempt == *attempt) {
            self.cross.certified.insert(attempt.id);
        }
        self.retire_decisions(self.read_store().watermark())?;
        Ok(KvApplyResult::Certified)
    }

    pub(crate) fn claim_request(
        &mut self,
        client: u64,
        sequence: u64,
        attempt: Attempt,
        replace: Option<TransactionId>,
    ) -> Result<RequestRecord, ConnectError> {
        let local = self.touch_session(client)?;
        if sequence <= local {
            return Err(ConnectError::aborted("sequence already used by a range-local request"));
        }
        if let Some(previous) = self.cross.requests.get(&client) {
            if previous.sequence > sequence {
                return Err(ConnectError::aborted("stale client sequence"));
            }
            if previous.sequence == sequence {
                if previous.attempt.fingerprint != attempt.fingerprint {
                    return Err(ConnectError::aborted("sequence reused for different request"));
                }
                if previous.receipt.is_some() || replace != Some(previous.attempt.id) {
                    return Ok(previous.clone());
                }
            } else if !previous.finished {
                return Err(ConnectError::unavailable("previous session request still in flight"));
            }
        }
        let record = RequestRecord { sequence, attempt, receipt: None, finished: false };
        self.cross.requests.insert(client, record.clone());
        Ok(record)
    }

    pub(crate) fn complete_request(
        &mut self,
        client: u64,
        sequence: u64,
        attempt: TransactionId,
        receipt: Option<Receipt>,
    ) -> Result<RequestRecord, ConnectError> {
        self.touch_session(client)?;
        let record = self
            .cross
            .requests
            .get_mut(&client)
            .filter(|record| record.sequence == sequence && record.attempt.id == attempt)
            .ok_or_else(|| ConnectError::aborted("session request was superseded"))?;
        if let Some(receipt) = receipt {
            if record.receipt.as_ref().is_some_and(|existing| existing != &receipt) {
                return Err(ConnectError::internal("session returned conflicting receipts"));
            }
            record.receipt = Some(receipt);
        }
        record.finished = true;
        Ok(record.clone())
    }

    pub(crate) fn conflicting_command(
        &self,
        revision: Version,
        command: &KvCommand,
    ) -> Option<(Vec<KeyRange>, Vec<KeyRange>)> {
        let (mut accesses, mut writes, client) = match command {
            KvCommand::Txn { client_id, txn, .. } => {
                (txn.txn.key_ranges(), txn.txn.write_ranges(), *client_id)
            }
            KvCommand::Put { client_id, namespace, key, .. }
            | KvCommand::Delete { client_id, namespace, key, .. } => {
                let keys = point(crate::v1::namespace_key(namespace, key));
                (vec![keys.clone()], vec![keys], *client_id)
            }
            KvCommand::ExpirePrefix { start, end, .. } => {
                let keys = (
                    Bound::Included(start.clone()),
                    end.as_ref().map_or(Bound::Unbounded, |end| Bound::Excluded(end.clone())),
                );
                (vec![keys.clone()], vec![keys], 0)
            }
            _ => return None,
        };
        if client != 0 {
            let mut key = vec![0xff, 0, 0];
            key.extend_from_slice(&client.to_be_bytes());
            let keys = point(key);
            accesses.push(keys.clone());
            writes.push(keys);
        }
        self.cross
            .deferred
            .blocks(&self.cross.admitted, revision, &accesses)
            .then_some((accesses, writes))
    }

    pub(crate) fn resolved(&self, revision: Version, keys: &[KeyRange]) -> bool {
        self.cross.deferred.resolved(&self.cross.admitted, revision, keys)
    }

    pub(crate) fn resolved_through(&self) -> Version {
        self.cross.deferred.resolved_through(&self.cross.admitted)
    }

    pub(crate) fn part_at(&self, attempt: &Attempt) -> Result<&Part, ConnectError> {
        let part = &self
            .cross
            .admitted
            .pending(attempt)
            .map_err(|error| admission_error(&error))?
            .ok_or_else(|| {
                ConnectError::failed_precondition("the range did not admit the attempt")
            })?
            .part;
        if self.closed < attempt.revision
            || self.cross.deferred.blocks(
                &self.cross.admitted,
                attempt.revision,
                &part.command.txn.key_ranges(),
            )
        {
            return Err(ConnectError::unavailable("earlier keys have not resolved"));
        }
        Ok(part)
    }

    pub(crate) async fn evaluate_cross(
        &self,
        attempt: &Attempt,
    ) -> Result<Vec<(usize, Option<bool>, bool)>, ConnectError> {
        let part = self.part_at(attempt)?;
        let store = self.read_store();
        let pin = store.pin(before(attempt.revision, store.applied())).map_err(storage_error)?;
        let mut votes = Vec::with_capacity(part.compares.len());
        for (&index, compare) in part.compares.iter().zip(&part.command.txn.compares) {
            let page = pin.scan(&compare.keys, usize::MAX).await.map_err(storage_error)?;
            let mut yes = true;
            for record in &page.kvs {
                yes &= compare
                    .holds(Some((record.mod_revision, &record.record)))
                    .map_err(|error| conflict_error(&error))?;
            }
            let absent = compare.holds(None).map_err(|error| conflict_error(&error))?;
            votes.push((index, (!page.kvs.is_empty()).then_some(yes), absent));
        }
        Ok(votes)
    }

    /// Dry-run the selected branch against the protected snapshot. This
    /// checks fallible operations before any participant writes.
    pub(crate) async fn preflight_cross(
        &self,
        attempt: &Attempt,
        succeeded: bool,
    ) -> Result<Vec<u8>, ConnectError> {
        let command = self.part_at(attempt)?.branch(succeeded);
        let store = self.read_store();
        let at = before(attempt.revision, store.applied());
        let pin = store.pin(at).map_err(storage_error)?;
        let mut visible = BTreeMap::new();
        for keys in command.txn.key_ranges() {
            let page = pin.scan(&keys, MAX_PREFLIGHT_KEYS).await.map_err(storage_error)?;
            if page.more {
                return Err(ConnectError::invalid_argument(
                    "cross-range preflight exceeds key limit",
                ));
            }
            for kv in page.kvs {
                visible.insert(
                    kv.key.clone(),
                    Exported { key: kv.key, version: kv.mod_revision, record: Some(kv.record) },
                );
                if visible.len() > MAX_PREFLIGHT_KEYS {
                    return Err(ConnectError::invalid_argument(
                        "cross-range preflight exceeds key limit",
                    ));
                }
            }
        }
        let scratch = Store::import(0, at, visible.into_values())
            .map_err(|error| ConnectError::internal("cannot stage a branch").with_source(error))?;
        let mut staged = KvState::new();
        staged.store = Arc::new(scratch);
        let KvApplyResult::Txn(mut response) =
            staged.apply_txn(attempt.revision, 0, 0, command, None).await?
        else {
            return Err(ConnectError::internal("unexpected staged transaction result"));
        };
        if response.encoded_len() as usize > MAX_RESULT_BYTES {
            return Err(ConnectError::invalid_argument(
                "cross-range transaction exceeds result size limit",
            ));
        }
        response.succeeded = succeeded;
        Ok(response.encode_to_vec())
    }

    pub(crate) async fn apply_cross_decision(
        &mut self,
        attempt: Attempt,
        decision: Decision,
        engine: Option<&mut Engine>,
    ) -> Result<KvApplyResult, ConnectError> {
        if let Some(decided) = self.cross.decided.get(&attempt.id) {
            if decided.attempt != attempt || decided.decision != decision {
                return Err(ConnectError::invalid_argument(
                    "attempt already has a different decision",
                ));
            }
            return Ok(KvApplyResult::Decided(decided.clone()));
        }
        let mut positions = Vec::new();
        let response = if let Decision::Commit { succeeded } = decision {
            let part = self.part_at(&attempt)?;
            positions.clone_from(if succeeded { &part.success } else { &part.failure });
            let command = part.branch(succeeded);
            let KvApplyResult::Txn(mut response) =
                self.apply_txn(attempt.revision, 0, 0, command, engine).await?
            else {
                return Err(ConnectError::internal("participant result was not a transaction"));
            };
            response.succeeded = succeeded;
            response.encode_to_vec()
        } else {
            Vec::new()
        };
        self.cross.admitted.release(&attempt).map_err(|error| admission_error(&error))?;
        let decided = Decided { attempt, decision, response, positions };
        self.cross.decided.insert(decided.attempt.id, decided.clone());
        Ok(KvApplyResult::Decided(decided))
    }
}

pub(crate) fn semantic_answer<T>(
    result: Result<T, ConnectError>,
) -> Result<Result<T, String>, ConnectError> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(error)
            if matches!(
                error.code,
                connectrpc::ErrorCode::InvalidArgument | connectrpc::ErrorCode::FailedPrecondition
            ) =>
        {
            Ok(Err(error.message.unwrap_or_else(|| "transaction refused".to_owned())))
        }
        Err(error) => Err(error),
    }
}
