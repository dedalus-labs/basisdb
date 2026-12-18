//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Durable admission votes for the timestamp commit protocol.
//!
//! A range applies this state in committed log order. A coordinator and a
//! recovery worker use the same rule to interpret the resulting votes.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, RangeBounds};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{KeyRange, Version};

pub type TransactionId = u128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Participant {
    pub range: u64,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub id: TransactionId,
    pub revision: Version,
    pub participants: BTreeSet<Participant>,
    /// Binds retries to the same transaction, including all participant parts.
    pub fingerprint: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    Late { closed: Version },
    Duplicate { closed: Version },
    Future { closed: Version },
    Compacted { closed: Version, watermark: Version },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Vote {
    Admitted,
    Refused(Refusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Voted(Vote),
    Missing { closed: Version },
}

/// A missing response is represented by the absence of a participant in the
/// map, and never by a vote. Every response describes this exact attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionOutcome {
    Pending,
    AllAdmitted,
    Aborted,
}

impl Attempt {
    pub fn admission_outcome(&self, statuses: &BTreeMap<Participant, Status>) -> AdmissionOutcome {
        let mut all_admitted = !self.participants.is_empty();
        for participant in &self.participants {
            match statuses.get(participant) {
                Some(Status::Voted(Vote::Admitted)) => {}
                Some(Status::Voted(Vote::Refused(_))) => return AdmissionOutcome::Aborted,
                Some(Status::Missing { closed }) if *closed >= self.revision => {
                    return AdmissionOutcome::Aborted;
                }
                _ => all_admitted = false,
            }
        }
        if all_admitted { AdmissionOutcome::AllAdmitted } else { AdmissionOutcome::Pending }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AdmissionError {
    #[error("Entry revision {entry} does not exceed closed revision {closed}.")]
    EntryOrder { entry: Version, closed: Version },
    #[error("Transaction identity {id:032x} belongs to a different attempt.")]
    IdentityMismatch { id: TransactionId },
    #[error("The transaction participant set does not name this range exactly once.")]
    Participants,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    attempt: Attempt,
    vote: Vote,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending<P> {
    pub snapshot: Option<Version>,
    pub part: P,
    pub writes: Vec<KeyRange>,
}

/// The admission portion of a replicated range checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admissions<P> {
    closed: Version,
    records: BTreeMap<TransactionId, Record>,
    /// Admitted work remains provisional until the outcome is applied.
    pending: BTreeMap<Version, Pending<P>>,
    /// Revisions above closed that are reserved by a successful admission.
    reserved: BTreeSet<Version>,
}

impl<P> Default for Admissions<P> {
    fn default() -> Self {
        Self {
            closed: 0,
            records: BTreeMap::new(),
            pending: BTreeMap::new(),
            reserved: BTreeSet::new(),
        }
    }
}

impl<P: Eq> Admissions<P> {
    pub fn closed(&self) -> Version {
        self.closed
    }

    pub fn is_reserved(&self, revision: Version) -> bool {
        self.reserved.contains(&revision)
    }

    /// Read only from an applied prefix of the authoritative range's log.
    pub fn status(&self, attempt: &Attempt) -> Result<Status, AdmissionError> {
        Ok(match self.record(attempt)? {
            Some(record) => Status::Voted(record.vote),
            None => Status::Missing { closed: self.closed },
        })
    }

    pub fn pending(&self, attempt: &Attempt) -> Result<Option<&Pending<P>>, AdmissionError> {
        if self.admitted(attempt)? {
            return Ok(self.pending.get(&attempt.revision));
        }
        Ok(None)
    }

    /// Release the pending work after applying a durable decision. The vote
    /// remains available to other participants that have yet to resolve.
    pub fn release(&mut self, attempt: &Attempt) -> Result<Option<Pending<P>>, AdmissionError> {
        if self.admitted(attempt)? {
            return Ok(self.pending.remove(&attempt.revision));
        }
        Ok(None)
    }

    /// The oldest timestamp needed by an unresolved admission.
    pub fn protected_revision(&self) -> Option<Version> {
        self.pending.iter().map(|(revision, pending)| pending.snapshot.unwrap_or(*revision)).min()
    }

    pub fn pending_attempts(&self) -> impl Iterator<Item = &Attempt> {
        self.records.values().filter_map(|record| {
            (record.vote == Vote::Admitted && self.pending.contains_key(&record.attempt.revision))
                .then_some(&record.attempt)
        })
    }

    /// Forget a vote after all participants durably applied the outcome and
    /// the transaction's revision is below their retention floor.
    pub fn forget(&mut self, attempt: &Attempt) -> Result<(), AdmissionError> {
        if self.pending(attempt)?.is_none() {
            self.records.remove(&attempt.id);
        }
        Ok(())
    }

    /// Apply an ordinary or empty entry's close.
    pub fn close(&mut self, entry: Version) -> Result<(), AdmissionError> {
        self.check_entry_order(entry)?;
        self.advance_closed(entry);
        Ok(())
    }

    /// Apply one committed admission entry. `max_lead` is expressed in
    /// revision units. The caller supplies the replicated watermark and range
    /// generation at this entry and validates the part's owned key spans.
    pub fn admit(
        &mut self,
        attempt: Attempt,
        entry: Version,
        local: Participant,
        request: Admission<P>,
    ) -> Result<Vote, AdmissionError> {
        self.check_entry_order(entry)?;
        let vote = if let Some(record) = self.record(&attempt)? {
            if record.vote == Vote::Admitted
                && self.pending.get(&attempt.revision).is_some_and(|previous| {
                    previous.snapshot != request.snapshot
                        || previous.part != request.part
                        || previous.writes != request.writes
                })
            {
                return Err(AdmissionError::IdentityMismatch { id: attempt.id });
            }
            record.vote
        } else {
            self.first_vote(attempt, entry, local, request)?
        };
        self.advance_closed(entry);
        Ok(vote)
    }

    fn first_vote(
        &mut self,
        attempt: Attempt,
        entry: Version,
        local: Participant,
        request: Admission<P>,
    ) -> Result<Vote, AdmissionError> {
        let Admission { snapshot, watermark, max_lead, part, writes } = request;
        let distinct_ranges: BTreeSet<_> =
            attempt.participants.iter().map(|peer| peer.range).collect();
        if !attempt.participants.contains(&local)
            || distinct_ranges.len() != attempt.participants.len()
        {
            return Err(AdmissionError::Participants);
        }
        let closed = self.closed;
        let revision = attempt.revision;
        let vote = if revision <= closed {
            Vote::Refused(Refusal::Late { closed })
        } else if self.reserved.contains(&revision) {
            Vote::Refused(Refusal::Duplicate { closed })
        } else if revision.saturating_sub(entry) > max_lead {
            Vote::Refused(Refusal::Future { closed })
        } else if snapshot.is_some_and(|snapshot| snapshot < watermark) {
            Vote::Refused(Refusal::Compacted { closed, watermark })
        } else {
            self.reserved.insert(revision);
            self.pending.insert(revision, Pending { snapshot, part, writes });
            Vote::Admitted
        };
        self.records.insert(attempt.id, Record { attempt, vote });
        Ok(vote)
    }

    fn admitted(&self, attempt: &Attempt) -> Result<bool, AdmissionError> {
        Ok(self.record(attempt)?.is_some_and(|record| record.vote == Vote::Admitted))
    }

    fn record(&self, attempt: &Attempt) -> Result<Option<&Record>, AdmissionError> {
        let record = self.records.get(&attempt.id);
        if record.is_some_and(|record| record.attempt != *attempt) {
            return Err(AdmissionError::IdentityMismatch { id: attempt.id });
        }
        Ok(record)
    }

    fn check_entry_order(&self, entry: Version) -> Result<(), AdmissionError> {
        if entry <= self.closed {
            return Err(AdmissionError::EntryOrder { entry, closed: self.closed });
        }
        Ok(())
    }

    fn advance_closed(&mut self, entry: Version) {
        self.closed = entry;
        while self.reserved.first().is_some_and(|revision| *revision <= entry) {
            self.reserved.pop_first();
        }
    }
}

pub struct Admission<P> {
    pub snapshot: Option<Version>,
    pub watermark: Version,
    pub max_lead: Version,
    pub part: P,
    pub writes: Vec<KeyRange>,
}

/// Committed entries whose effects must wait for overlapping earlier work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Deferred<E>(BTreeMap<Version, DeferredEntry<E>>);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredEntry<E> {
    pub entry: E,
    /// All compares, reads and writes the entry may perform.
    pub accesses: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
}

impl<E> Default for Deferred<E> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<E> Deferred<E> {
    /// A range may hand off ownership only after every queued operation applies.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn resolved_through<P>(&self, admitted: &Admissions<P>) -> Version {
        let pending = admitted
            .pending
            .iter()
            .find(|(_, part)| !part.writes.is_empty())
            .map(|(&revision, _)| revision);
        let deferred =
            self.0.iter().find(|(_, part)| !part.writes.is_empty()).map(|(&revision, _)| revision);
        pending
            .into_iter()
            .chain(deferred)
            .min()
            .map_or(admitted.closed, |revision| admitted.closed.min(revision.saturating_sub(1)))
    }
    /// Whether work at `revision` must wait. Only strictly earlier writes
    /// can block the entry, including writes of entries already deferred.
    pub fn blocks<P>(
        &self,
        admitted: &Admissions<P>,
        revision: Version,
        accesses: &[KeyRange],
    ) -> bool {
        self.overlaps(admitted, ..revision, accesses)
    }

    /// Whether a snapshot has a final answer for the requested spans.
    pub fn resolved<P>(
        &self,
        admitted: &Admissions<P>,
        snapshot: Version,
        keys: &[KeyRange],
    ) -> bool {
        admitted.closed >= snapshot && !self.overlaps(admitted, ..=snapshot, keys)
    }

    /// Retain the first committed entry at this timestamp on duplicate enqueue.
    pub fn enqueue(&mut self, revision: Version, entry: DeferredEntry<E>) {
        self.0.entry(revision).or_insert(entry);
    }

    /// The caller applies each returned entry before taking the next one.
    pub fn take_ready<P>(&mut self, admitted: &Admissions<P>) -> Option<(Version, E)> {
        let (&revision, _) = self
            .0
            .iter()
            .find(|(revision, deferred)| !self.blocks(admitted, **revision, &deferred.accesses))?;
        self.0.remove(&revision).map(|deferred| (revision, deferred.entry))
    }

    fn overlaps<P>(
        &self,
        admitted: &Admissions<P>,
        revisions: impl RangeBounds<Version> + Clone,
        spans: &[KeyRange],
    ) -> bool {
        admitted
            .pending
            .range(revisions.clone())
            .map(|(_, pending)| pending.writes.as_slice())
            .chain(self.0.range(revisions).map(|(_, deferred)| deferred.writes.as_slice()))
            .any(|writes| intersects(spans, writes))
    }
}

fn intersects(left: &[KeyRange], right: &[KeyRange]) -> bool {
    left.iter().any(|left| {
        let start = first_key(&left.0);
        right.iter().any(|right| {
            let other = first_key(&right.0);
            let first = start.as_ref().max(other.as_ref());
            includes_end(&left.1, first) && includes_end(&right.1, first)
        })
    })
}

fn first_key(start: &Bound<Vec<u8>>) -> Cow<'_, [u8]> {
    match start {
        Bound::Unbounded => Cow::Borrowed(&[]),
        Bound::Included(key) => Cow::Borrowed(key),
        Bound::Excluded(key) => {
            let mut next = key.clone();
            next.push(0);
            Cow::Owned(next)
        }
    }
}

fn includes_end(end: &Bound<Vec<u8>>, key: &[u8]) -> bool {
    match end {
        Bound::Unbounded => true,
        Bound::Included(end) => key <= end.as_slice(),
        Bound::Excluded(end) => key < end.as_slice(),
    }
}
