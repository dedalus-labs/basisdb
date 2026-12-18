//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Coordinating a timestamped transaction from durable participant votes.

use std::collections::BTreeMap;

use basisdb_mvcc::Op;
use basisdb_mvcc::admission::{AdmissionOutcome, Attempt, Participant, Status, TransactionId};
use basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::op_result::Response as OpResponse;
use basisdb_proto::generated::basisdb::kv::v1::{
    OpResult, TransactionPending, TransactionStatusResponse, TxnResponse,
    transaction_status_response,
};
use buffa::Message;
use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
use futures_util::future::{join_all, try_join_all};
use sha2::{Digest, Sha256};
use tokio::time::{Duration, Instant, sleep, timeout};

use crate::clock::Clock;
use crate::cross_range::{self, Decided, Decision, MAX_RESULT_BYTES, Part, Receipt};
use crate::range::{RangeId, Ranges};
use crate::service::KvApi;
use crate::transport::{RangeAnswer, RangeCall};
use crate::txn::TxnCommand;

const DEADLINE: Duration = Duration::from_secs(5);
const RETRY_DELAY: Duration = Duration::from_millis(20);

impl KvApi {
    pub(crate) async fn cross_txn(
        &self,
        txn: TxnCommand,
        client: u64,
        sequence: u64,
    ) -> Result<TxnResponse, ConnectError> {
        let clock = self.ranges.first().runtime.clock.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition(
                "cross-range transactions require timestamp revisions",
            )
        })?;
        let encoded = postcard::to_stdvec(&txn)
            .map_err(|_| ConnectError::internal("could not encode transaction"))?;
        let fingerprint = Sha256::digest(encoded).into();
        let session = if client == 0 {
            None
        } else {
            let range = client >> 32;
            if range == 0 {
                return Err(ConnectError::failed_precondition(
                    "register a new session for cross-range requests",
                ));
            }
            Some(Session {
                client,
                sequence,
                home: Participant {
                    range,
                    generation: self.ranges.generation(&*self.ranges.select(range)?),
                },
            })
        };
        let deadline = Instant::now() + DEADLINE;
        let mut minimum = 0;
        let mut replace = None;
        loop {
            let parts = cross_range::plan(&self.ranges, &txn)?;
            if parts.is_empty() {
                return Err(ConnectError::invalid_argument(
                    "transaction has no participating spans",
                ));
            }
            let mut id = [0; 16];
            getrandom::fill(&mut id)
                .map_err(|_| ConnectError::internal("could not allocate a transaction identity"))?;
            let mut attempt = Attempt {
                id: u128::from_le_bytes(id),
                revision: clock.attempt(minimum).map_err(|error| error.connect_error())?,
                participants: parts.keys().copied().collect(),
                fingerprint,
            };
            if let Some(session) = session {
                match call(&self.ranges, session.home, session.claim(attempt, replace)).await? {
                    RangeAnswer::SessionRequest(record) => {
                        if let Some(receipt) = record.receipt {
                            return unpack(receipt);
                        }
                        attempt = record.attempt;
                    }
                    _ => return Err(ConnectError::internal("unexpected session claim")),
                }
            }
            let admit = join_all(parts.iter().map(|(&participant, part)| {
                call(
                    &self.ranges,
                    participant,
                    RangeCall::Admit { attempt: attempt.clone(), part: part.clone() },
                )
            }));
            let result = tokio::time::timeout_at(deadline, async {
                // A lost admission reply does not determine the outcome.
                if attempt.participants.iter().copied().eq(parts.keys().copied()) {
                    admit.await;
                }
                self.resolve_until(&attempt, deadline).await
            })
            .await
            .map_err(|_| self.ambiguous(&attempt))??;
            let (decision, answers) = result;
            match decision {
                Decision::Abort if Instant::now() < deadline => {
                    minimum = attempt.revision + 1;
                    replace = Some(attempt.id);
                }
                Decision::Abort => return self.complete(session, &attempt, Receipt::Aborted).await,
                Decision::Refuse(message) => {
                    let receipt = Receipt::Refused(message);
                    return self.complete(session, &attempt, receipt).await;
                }
                Decision::Commit { succeeded } => {
                    clock
                        .acknowledge(attempt.revision)
                        .await
                        .map_err(|_| self.ambiguous(&attempt))?;
                    let response = combine(&txn, &parts, answers, attempt.revision, succeeded)?;
                    if let Some(session) = session {
                        return self
                            .complete(
                                Some(session),
                                &attempt,
                                Receipt::Response(response.encode_to_vec()),
                            )
                            .await;
                    }
                    return Ok(response);
                }
            }
        }
    }

    async fn complete(
        &self,
        session: Option<Session>,
        attempt: &Attempt,
        receipt: Receipt,
    ) -> Result<TxnResponse, ConnectError> {
        if let Some(session) = session {
            let request = RangeCall::Complete {
                client: session.client,
                sequence: session.sequence,
                attempt: attempt.id,
                receipt: Some(receipt.clone()),
            };
            call(&self.ranges, session.home, request).await.map_err(|_| self.ambiguous(attempt))?;
        }
        unpack(receipt)
    }

    async fn resolve_until(
        &self,
        attempt: &Attempt,
        deadline: Instant,
    ) -> Result<(Decision, Vec<Decided>), ConnectError> {
        loop {
            match resolve(&self.ranges, attempt, true).await {
                Ok(result) => return Ok(result),
                Err(_) if Instant::now() < deadline => sleep(RETRY_DELAY).await,
                Err(_) => return Err(self.ambiguous(attempt)),
            }
        }
    }

    fn ambiguous(&self, attempt: &Attempt) -> ConnectError {
        let error = ambiguous(attempt);
        match self.ranges.transport().transaction_token(attempt) {
            Ok(token) => {
                let pending = TransactionPending { token, ..Default::default() };
                error.with_detail(ErrorDetail::from_message(
                    "basisdb.kv.v1.TransactionPending",
                    &pending,
                ))
            }
            Err(_) => error,
        }
    }

    pub(crate) async fn transaction_outcome(
        &self,
        token: &[u8],
    ) -> Result<TransactionStatusResponse, ConnectError> {
        use transaction_status_response::State;
        let attempt = self.ranges.transport().open_transaction_token(token)?;
        let mut response =
            TransactionStatusResponse { revision: attempt.revision, ..Default::default() };
        response.state = match timeout(DEADLINE, resolve(&self.ranges, &attempt, true)).await {
            Ok(Ok((Decision::Commit { succeeded }, _))) => {
                let clock =
                    self.ranges.first().runtime.clock.as_ref().ok_or_else(|| {
                        ConnectError::failed_precondition("timestamp mode required")
                    })?;
                clock.acknowledge(attempt.revision).await.map_err(|_| self.ambiguous(&attempt))?;
                response.succeeded = succeeded;
                State::STATE_COMMITTED.into()
            }
            Ok(Ok((Decision::Abort, _))) => State::STATE_ABORTED.into(),
            Ok(Ok((Decision::Refuse(refusal), _))) => {
                response.refusal = refusal;
                State::STATE_REFUSED.into()
            }
            Ok(Err(error)) if error.code == ErrorCode::OutOfRange => State::STATE_COMPACTED.into(),
            _ => State::STATE_PENDING.into(),
        };
        Ok(response)
    }

    /// Every participant can recover a decision after the proposing node goes away.
    pub(crate) async fn recover_cross_transactions(&self) {
        let Some(clock) = self.ranges.first().runtime.clock.as_ref() else {
            std::future::pending::<()>().await;
            return;
        };
        loop {
            sleep(Duration::from_millis(100)).await;
            let attempts = recoverable(&self.ranges, clock).await;
            let work = join_all(attempts.values().map(|(attempt, session)| {
                timeout(Duration::from_millis(500), async {
                    let result = resolve(&self.ranges, attempt, false).await;
                    if result.is_ok() {
                        let certificates = attempt.participants.iter().map(|&participant| {
                            call(&self.ranges, participant, RangeCall::Certify(attempt.clone()))
                        });
                        join_all(certificates).await;
                    }
                    if let Some(session) = session
                        && (result.is_ok()
                            || result.is_err_and(|error| error.code == ErrorCode::OutOfRange))
                    {
                        let request = RangeCall::Complete {
                            client: session.client,
                            sequence: session.sequence,
                            attempt: attempt.id,
                            receipt: None,
                        };
                        let _ = call(&self.ranges, session.home, request).await;
                    }
                })
            }));
            work.await;
        }
    }
}

#[derive(Clone, Copy)]
struct Session {
    home: Participant,
    client: u64,
    sequence: u64,
}

impl Session {
    fn claim(self, attempt: Attempt, replace: Option<TransactionId>) -> RangeCall {
        RangeCall::Claim { client: self.client, sequence: self.sequence, attempt, replace }
    }
}

fn unpack(receipt: Receipt) -> Result<TxnResponse, ConnectError> {
    match receipt {
        Receipt::Response(response) => TxnResponse::decode_from_slice(&response)
            .map_err(|_| ConnectError::internal("could not decode session transaction result")),
        Receipt::Refused(message) => Err(ConnectError::invalid_argument(message)),
        Receipt::Aborted => Err(ConnectError::aborted("late transaction admission")),
    }
}

async fn recoverable(
    ranges: &Ranges,
    clock: &Clock,
) -> BTreeMap<TransactionId, (Attempt, Option<Session>)> {
    let mut attempts = BTreeMap::new();
    for range in ranges.iter().filter(|range| range.runtime.progress().is_leader) {
        let state = range.state.read().await;
        for attempt in state.cross.admitted.pending_attempts() {
            if clock.recovery_due(attempt.revision) {
                attempts.entry(attempt.id).or_insert_with(|| (attempt.clone(), None));
            }
        }
        for (&id, decision) in &state.cross.decided {
            if !state.cross.certified.contains(&id) && clock.recovery_due(decision.attempt.revision)
            {
                attempts.entry(id).or_insert_with(|| (decision.attempt.clone(), None));
            }
        }
        for (&client, request) in &state.cross.requests {
            if !request.finished && clock.recovery_due(request.attempt.revision) {
                let session = Session {
                    client,
                    sequence: request.sequence,
                    home: Participant { range: range.id.0, generation: ranges.generation(&range) },
                };
                attempts.insert(request.attempt.id, (request.attempt.clone(), Some(session)));
            }
        }
    }
    attempts
}

async fn call(
    ranges: &Ranges,
    participant: Participant,
    request: RangeCall,
) -> Result<RangeAnswer, ConnectError> {
    let id = RangeId(participant.range);
    if let Some(range) = ranges.get(id)
        && ranges.generation(&range) != 0
    {
        return ranges.call(&range, request).await;
    }
    let successor = crate::meta::successor(ranges, id).await?;
    let forwarded = match request {
        RangeCall::Status(attempt) => RangeCall::HistoricalStatus(id.0, attempt),
        RangeCall::Claim { .. } | RangeCall::Complete { .. } => request,
        RangeCall::Certify(_) => return Ok(RangeAnswer::Certified),
        RangeCall::Decide { attempt, decision: Decision::Abort } => {
            return Ok(RangeAnswer::Decided(Decided {
                attempt,
                decision: Decision::Abort,
                response: Vec::new(),
                positions: Vec::new(),
            }));
        }
        _ => return Err(ConnectError::unavailable("participant range has retired")),
    };
    ranges.call(&successor, forwarded).await
}

async fn resolve(
    ranges: &std::sync::Arc<Ranges>,
    attempt: &Attempt,
    foreground: bool,
) -> Result<(Decision, Vec<Decided>), ConnectError> {
    let observations = join_all(attempt.participants.iter().map(|&participant| async move {
        let mut status = call(ranges, participant, RangeCall::Status(attempt.clone())).await?;
        if matches!(status, RangeAnswer::Status(Status::Missing { closed }) if closed < attempt.revision) {
            call(ranges, participant, RangeCall::Close(attempt.revision)).await?;
            status = call(ranges, participant, RangeCall::Status(attempt.clone())).await?;
        }
        Ok::<_, ConnectError>((participant, status))
    }))
    .await;
    let mut statuses = BTreeMap::new();
    let mut decided = None;
    let mut known = BTreeMap::new();
    let mut compacted = Vec::new();
    for (participant, response) in observations.into_iter().flatten() {
        match response {
            RangeAnswer::Status(status) => {
                statuses.insert(participant, status);
            }
            RangeAnswer::Decided(outcome) => {
                if decided.as_ref().is_some_and(|decision| decision != &outcome.decision) {
                    return Err(ConnectError::internal("participants disagree on the decision"));
                }
                decided = Some(outcome.decision.clone());
                known.insert(participant, outcome);
            }
            RangeAnswer::Compacted => compacted.push(participant),
            _ => return Err(ConnectError::internal("unexpected participant status")),
        }
    }
    if !compacted.is_empty() {
        // If a range has already dropped a completed outcome, every
        // participant had applied it before that drop. Recheck a live vote
        // after the compacted reply before using compaction as a refusal.
        let mut pending_witness = false;
        if decided.is_none() {
            for (&peer, status) in &statuses {
                if matches!(status, Status::Voted(basisdb_mvcc::admission::Vote::Admitted))
                    && matches!(
                        call(ranges, peer, RangeCall::Status(attempt.clone())).await,
                        Ok(RangeAnswer::Status(Status::Voted(
                            basisdb_mvcc::admission::Vote::Admitted
                        )))
                    )
                {
                    pending_witness = true;
                    break;
                }
            }
        }
        if !pending_witness {
            return Err(ConnectError::out_of_range("transaction outcome was compacted"));
        }
        for participant in compacted {
            statuses.insert(participant, Status::Missing { closed: attempt.revision });
        }
    }
    let decision = match decided {
        Some(decision) => decision,
        None => match attempt.admission_outcome(&statuses) {
            AdmissionOutcome::Aborted => Decision::Abort,
            AdmissionOutcome::Pending => return Err(ambiguous(attempt)),
            AdmissionOutcome::AllAdmitted => {
                // Compare answers become final after the timestamp and all
                // earlier overlapping work have resolved.
                let close = attempt.participants.iter().map(|&participant| {
                    call(ranges, participant, RangeCall::Close(attempt.revision))
                });
                try_join_all(close).await?;
                let (decision, responses) = choose(ranges, attempt).await?;
                if foreground && matches!(decision, Decision::Commit { .. }) {
                    let ranges = ranges.clone();
                    let attempt = attempt.clone();
                    let selected = decision.clone();
                    let answers = responses
                        .into_iter()
                        .map(|response| Decided {
                            attempt: attempt.clone(),
                            decision: selected.clone(),
                            positions: Vec::new(),
                            response,
                        })
                        .collect();
                    tokio::spawn(async move {
                        // Any participant can reconstruct this decision if
                        // the coordinator disappears before delivery.
                        let _ = timeout(
                            DEADLINE,
                            materialize(&ranges, &attempt, &selected, &BTreeMap::new()),
                        )
                        .await;
                    });
                    return Ok((decision, answers));
                }
                decision
            }
        },
    };
    let answers = materialize(ranges, attempt, &decision, &known).await?;
    Ok((decision, answers))
}

async fn materialize(
    ranges: &Ranges,
    attempt: &Attempt,
    selected: &Decision,
    known: &BTreeMap<Participant, Decided>,
) -> Result<Vec<Decided>, ConnectError> {
    try_join_all(attempt.participants.iter().map(|&participant| async move {
        if let Some(answer) = known.get(&participant) {
            return Ok(answer.clone());
        }
        match call(
            ranges,
            participant,
            RangeCall::Decide { attempt: attempt.clone(), decision: selected.clone() },
        )
        .await?
        {
            RangeAnswer::Decided(answer)
                if answer.attempt == *attempt && answer.decision == *selected =>
            {
                Ok(answer)
            }
            _ => Err(ConnectError::internal("unexpected participant decision")),
        }
    }))
    .await
}

async fn choose(
    ranges: &Ranges,
    attempt: &Attempt,
) -> Result<(Decision, Vec<Vec<u8>>), ConnectError> {
    let comparisons = try_join_all(
        attempt
            .participants
            .iter()
            .map(|&participant| call(ranges, participant, RangeCall::Compare(attempt.clone()))),
    )
    .await?;
    let mut predicates = BTreeMap::<usize, (Option<bool>, bool)>::new();
    for answer in comparisons {
        match answer {
            RangeAnswer::Compared(Ok(votes)) => {
                for (index, bit, absent) in votes {
                    let predicate = predicates.entry(index).or_insert((None, absent));
                    if let Some(bit) = bit {
                        predicate.0 = Some(predicate.0.unwrap_or(true) && bit);
                    }
                }
            }
            RangeAnswer::Compared(Err(reason)) => {
                return Ok((Decision::Refuse(reason), Vec::new()));
            }
            _ => return Err(ConnectError::internal("unexpected compare answer")),
        }
    }
    let succeeded = predicates.values().all(|(bit, absent)| bit.unwrap_or(*absent));
    let checks = try_join_all(attempt.participants.iter().map(|&participant| {
        call(ranges, participant, RangeCall::Preflight { attempt: attempt.clone(), succeeded })
    }))
    .await?;
    let mut bytes = 0_usize;
    let mut responses = Vec::with_capacity(checks.len());
    for answer in checks {
        match answer {
            RangeAnswer::Preflight(Ok(response)) => {
                bytes = bytes.saturating_add(response.len());
                responses.push(response);
            }
            RangeAnswer::Preflight(Err(reason)) => {
                return Ok((Decision::Refuse(reason), Vec::new()));
            }
            _ => return Err(ConnectError::internal("unexpected branch preflight")),
        }
    }
    if bytes > MAX_RESULT_BYTES {
        return Ok((
            Decision::Refuse("cross-range transaction exceeds result size limit".to_owned()),
            Vec::new(),
        ));
    }
    Ok((Decision::Commit { succeeded }, responses))
}

fn combine(
    txn: &TxnCommand,
    parts: &BTreeMap<Participant, Part>,
    answers: Vec<Decided>,
    revision: u64,
    succeeded: bool,
) -> Result<TxnResponse, ConnectError> {
    let ops = if succeeded { &txn.txn.success } else { &txn.txn.failure };
    let mut by_index = vec![Vec::new(); ops.len()];
    for (index, answer) in answers.into_iter().enumerate() {
        let response = TxnResponse::decode_from_slice(&answer.response)
            .map_err(|_| ConnectError::internal("invalid participant transaction result"))?;
        let positions = if answer.positions.is_empty() && !response.responses.is_empty() {
            let part = parts
                .values()
                .nth(index)
                .ok_or_else(|| ConnectError::internal("missing participant mapping"))?;
            if succeeded { &part.success } else { &part.failure }
        } else {
            &answer.positions
        };
        if positions.len() != response.responses.len() {
            return Err(ConnectError::internal(
                "participant returned the wrong number of responses",
            ));
        }
        for (&index, result) in positions.iter().zip(response.responses) {
            by_index[index].push(result);
        }
    }
    let responses = ops
        .iter()
        .zip(by_index)
        .map(|(op, fragments)| merge_op(op, fragments, revision))
        .collect::<Result<_, _>>()?;
    Ok(TxnResponse { revision, succeeded, responses, ..Default::default() })
}

fn merge_op(op: &Op, fragments: Vec<OpResult>, revision: u64) -> Result<OpResult, ConnectError> {
    let response = match op {
        Op::Range { limit, .. } => {
            let mut merged = basisdb_proto::generated::basisdb::kv::v1::RangeResponse {
                revision,
                ..Default::default()
            };
            for fragment in fragments {
                let Some(OpResponse::ResponseRange(fragment)) = fragment.response else {
                    return Err(ConnectError::internal("expected a range result"));
                };
                let remaining = limit.saturating_sub(merged.kvs.len());
                merged.more |= fragment.more || fragment.kvs.len() > remaining;
                merged.count = merged.count.saturating_add(fragment.count).min(*limit as u64);
                merged.kvs.extend(fragment.kvs.into_iter().take(remaining));
            }
            OpResponse::from(merged)
        }
        Op::DeleteRange { .. } => {
            let mut merged =
                basisdb_proto::generated::basisdb::kv::v1::DeleteRangeOpResult::default();
            for fragment in fragments {
                let Some(OpResponse::ResponseDeleteRange(fragment)) = fragment.response else {
                    return Err(ConnectError::internal("expected a range delete result"));
                };
                merged.deleted = merged.deleted.saturating_add(fragment.deleted);
                merged.prev_kvs.extend(fragment.prev_kvs);
            }
            OpResponse::from(merged)
        }
        _ => {
            let mut fragments = fragments.into_iter();
            let result = fragments
                .next()
                .ok_or_else(|| ConnectError::internal("missing operation result"))?;
            if fragments.next().is_some() {
                return Err(ConnectError::internal("duplicate operation result"));
            }
            return Ok(result);
        }
    };
    Ok(OpResult { response: Some(response), ..Default::default() })
}

fn ambiguous(attempt: &Attempt) -> ConnectError {
    ConnectError::new(
        ErrorCode::Unavailable,
        format!(
            "transaction {:032x} at revision {} has an unknown outcome",
            attempt.id, attempt.revision
        ),
    )
}
