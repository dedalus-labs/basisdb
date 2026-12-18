//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Admission and recovery across independent committed logs.

use std::collections::BTreeMap;
use std::ops::Bound;

use basisdb_mvcc::admission::{
    Admission, AdmissionError, AdmissionOutcome, Admissions, Attempt, Deferred, DeferredEntry,
    Participant, Refusal, Status, Vote,
};
use basisdb_mvcc::{KeyRange, Op, Txn, Value, Version};
const REVISION: Version = 20;

fn participant(range: u64) -> Participant {
    Participant { range, generation: 1 }
}

fn attempt(count: u64) -> Attempt {
    Attempt {
        id: 1,
        revision: REVISION,
        participants: (0..count).map(participant).collect(),
        fingerprint: [7; 32],
    }
}

fn request(part: u64) -> Admission<u64> {
    Admission { snapshot: None, watermark: 0, max_lead: REVISION, part, writes: Vec::new() }
}

#[test]
fn admission_checks_committed_closed_at_apply() -> Result<(), AdmissionError> {
    let mut log = Admissions::default();
    let attempt = attempt(2);
    log.close(REVISION)?;
    assert_eq!(log.status(&attempt)?, Status::Missing { closed: REVISION });
    let refusal = Vote::Refused(Refusal::Late { closed: REVISION });
    assert_eq!(log.admit(attempt.clone(), REVISION + 1, participant(0), request(5))?, refusal);
    assert_eq!(log.admit(attempt, REVISION + 2, participant(0), request(5))?, refusal);
    assert_eq!(log.closed(), REVISION + 2);
    assert_eq!(
        log.close(REVISION),
        Err(AdmissionError::EntryOrder { closed: REVISION + 2, entry: REVISION })
    );
    Ok(())
}

#[test]
fn duplicate_attempt_preserves_durable_answer() -> Result<(), AdmissionError> {
    let mut log = Admissions::default();
    let attempt = attempt(2);
    assert_eq!(log.admit(attempt.clone(), 1, participant(0), request(5))?, Vote::Admitted);
    assert!(log.is_reserved(REVISION));
    let collision = Attempt { id: 2, ..attempt.clone() };
    let refusal = Vote::Refused(Refusal::Duplicate { closed: 1 });
    assert_eq!(log.admit(collision.clone(), 2, participant(0), request(8))?, refusal);
    log.close(REVISION)?;
    assert!(!log.is_reserved(REVISION));
    assert_eq!(log.admit(collision, REVISION + 1, participant(0), request(8))?, refusal);
    assert_eq!(
        log.admit(attempt.clone(), REVISION + 2, participant(0), request(6)),
        Err(AdmissionError::IdentityMismatch { id: attempt.id })
    );
    assert_eq!(
        log.admit(attempt.clone(), REVISION + 2, participant(0), request(5))?,
        Vote::Admitted
    );
    assert_eq!(log.pending(&attempt)?.map(|pending| pending.part), Some(5));
    let rebound = Attempt { revision: REVISION + 5, ..attempt };
    assert_eq!(log.status(&rebound), Err(AdmissionError::IdentityMismatch { id: rebound.id }));
    Ok(())
}

#[test]
fn future_and_compacted_refusals_stay_final() -> Result<(), AdmissionError> {
    let mut log = Admissions::default();
    let future = attempt(2);
    let request_too_early = Admission { max_lead: 1, ..request(5) };
    let refusal = Vote::Refused(Refusal::Future { closed: 0 });
    assert_eq!(log.admit(future.clone(), 1, participant(0), request_too_early)?, refusal);
    assert_eq!(log.admit(future.clone(), 2, participant(0), request(5))?, refusal);

    let compacted = Attempt { id: 2, ..future };
    let request_compacted = Admission { snapshot: Some(2), watermark: 3, ..request(8) };
    let refusal = Vote::Refused(Refusal::Compacted { closed: 2, watermark: 3 });
    assert_eq!(log.admit(compacted.clone(), 3, participant(0), request_compacted)?, refusal);
    assert_eq!(log.status(&compacted)?, Status::Voted(refusal));
    assert!(log.pending(&compacted)?.is_none());
    Ok(())
}

#[test]
fn replay_after_retiring_a_decision_cannot_recreate_its_intent() -> Result<(), AdmissionError> {
    let mut log = Admissions::default();
    let attempt = attempt(2);
    let local = participant(0);
    assert_eq!(log.admit(attempt.clone(), 1, local, request(5))?, Vote::Admitted);
    log.close(REVISION + 1)?;
    assert!(log.release(&attempt)?.is_some());
    log.forget(&attempt)?;
    let replay = Admission { watermark: REVISION + 1, ..request(5) };
    assert_eq!(
        log.admit(attempt.clone(), REVISION + 2, local, replay)?,
        Vote::Refused(Refusal::Late { closed: REVISION + 1 })
    );
    assert!(log.pending(&attempt)?.is_none());
    Ok(())
}

#[test]
fn missing_or_stale_participant_never_votes() {
    let attempt = attempt(2);
    let mut statuses = BTreeMap::from([
        (participant(0), Status::Voted(Vote::Admitted)),
        (Participant { range: 1, generation: 0 }, Status::Voted(Vote::Admitted)),
    ]);
    assert_eq!(attempt.admission_outcome(&statuses), AdmissionOutcome::Pending);
    statuses.insert(participant(1), Status::Missing { closed: REVISION - 1 });
    assert_eq!(attempt.admission_outcome(&statuses), AdmissionOutcome::Pending);
    statuses.insert(participant(1), Status::Missing { closed: REVISION });
    assert_eq!(attempt.admission_outcome(&statuses), AdmissionOutcome::Aborted);
}

fn point(key: &[u8]) -> KeyRange {
    (Bound::Included(key.to_vec()), Bound::Included(key.to_vec()))
}

#[test]
fn deferred_entry_blocks_later_overlaps() -> Result<(), Box<dyn std::error::Error>> {
    let mut admitted = Admissions::default();
    let mut deferred = Deferred::default();
    let attempt = Attempt { id: u128::MAX, ..attempt(2) };
    let txn = Txn {
        success: vec![Op::Range { keys: point(b"c"), limit: 1 }],
        failure: vec![Op::Put { key: b"a".to_vec(), value: Value::Null }],
        ..Txn::default()
    };
    let admission = Admission { snapshot: Some(5), writes: txn.write_ranges(), ..request(1) };
    assert_eq!(admitted.admit(attempt.clone(), 10, participant(0), admission)?, Vote::Admitted);
    admitted.close(23)?;
    assert_eq!(admitted.protected_revision(), Some(5));

    // An entry reading a waits to write b. A later writer of b must wait
    // for that deferred write even though it never touches a.
    let first = DeferredEntry {
        entry: 21,
        accesses: vec![point(b"a"), point(b"b")],
        writes: vec![point(b"b")],
    };
    assert!(deferred.blocks(&admitted, 21, &first.accesses));
    deferred.enqueue(21, first);
    let second =
        DeferredEntry { entry: 22, accesses: vec![point(b"b")], writes: vec![point(b"b")] };
    assert!(deferred.blocks(&admitted, 22, &second.accesses));
    deferred.enqueue(22, second);
    deferred.enqueue(
        23,
        DeferredEntry { entry: 23, accesses: vec![point(b"c")], writes: vec![point(b"c")] },
    );
    assert_eq!(deferred.take_ready(&admitted), Some((23, 23)));
    assert!(deferred.take_ready(&admitted).is_none());
    assert!(!deferred.resolved(&admitted, 20, &[point(b"a")]));
    assert!(deferred.resolved(&admitted, 20, &[point(b"b")]));
    assert!(!deferred.resolved(&admitted, 21, &[point(b"b")]));
    assert!(deferred.resolved(&admitted, 23, &[point(b"c")]));
    assert!(!deferred.resolved(&admitted, 24, &[point(b"c")]));
    let empty = (Bound::Excluded(b"a".to_vec()), Bound::Excluded(b"a\0".to_vec()));
    assert!(deferred.resolved(&admitted, 23, &[empty]));

    let checkpoint = serde_json::to_vec(&(admitted, deferred))?;
    let (mut admitted, mut deferred): (Admissions<u64>, Deferred<u64>) =
        serde_json::from_slice(&checkpoint)?;
    assert!(deferred.take_ready(&admitted).is_none());
    assert_eq!(admitted.release(&attempt)?.map(|pending| pending.part), Some(1));
    assert!(admitted.release(&attempt)?.is_none());
    assert_eq!(admitted.status(&attempt)?, Status::Voted(Vote::Admitted));
    assert_eq!(admitted.protected_revision(), None);
    assert_eq!(deferred.take_ready(&admitted), Some((21, 21)));
    assert_eq!(deferred.take_ready(&admitted), Some((22, 22)));
    assert!(deferred.resolved(&admitted, 23, &[point(b"b")]));
    Ok(())
}

#[test]
fn cross_range_admission_recovers_from_committed_logs() -> Result<(), AdmissionError> {
    for count in 2..=4 {
        // Per participant, enumerate close before delivery, delivery of Admit,
        // and delivery of its reply. Recovery starts from committed logs.
        for schedule in 0..1 << (3 * count) {
            check_recovery(count, schedule)?;
        }
    }
    Ok(())
}

fn check_recovery(count: u64, schedule: u64) -> Result<(), AdmissionError> {
    let attempt = attempt(count);
    let mut logs: BTreeMap<_, Admissions<_>> =
        attempt.participants.iter().map(|&peer| (peer, Admissions::default())).collect();
    let mut replies = BTreeMap::new();
    let mut expected = AdmissionOutcome::AllAdmitted;
    for (&peer, range) in &mut logs {
        let flags = schedule >> (3 * peer.range);
        let close_first = flags & 1 != 0;
        let receive_admission = flags & 2 != 0;
        let receive_reply = flags & 4 != 0;
        if close_first || !receive_admission {
            expected = AdmissionOutcome::Aborted;
        }
        if close_first {
            range.close(REVISION)?;
        }
        if receive_admission {
            let vote =
                range.admit(attempt.clone(), range.closed() + 1, peer, request(peer.range))?;
            if receive_reply {
                replies.insert(peer, Status::Voted(vote));
            }
        }
    }

    let before_crash = attempt.admission_outcome(&replies);
    if before_crash != AdmissionOutcome::Pending {
        assert_eq!(before_crash, expected);
    }

    // The coordinator crashes. Recovery starts with no replies and closes
    // missing votes before reaching a final conclusion.
    let mut recovered = BTreeMap::new();
    for (peer, range) in &mut logs {
        if range.closed() < REVISION {
            range.close(REVISION)?;
        }
        recovered.insert(*peer, range.status(&attempt)?);
        let outcome = attempt.admission_outcome(&recovered);
        if outcome != AdmissionOutcome::Pending {
            assert_eq!(outcome, expected);
        }
    }
    assert_eq!(attempt.admission_outcome(&recovered), expected);

    // An old message arriving after recovery cannot change the conclusion.
    for (peer, range) in &mut logs {
        range.admit(attempt.clone(), range.closed() + 1, *peer, request(peer.range))?;
        recovered.insert(*peer, range.status(&attempt)?);
    }
    assert_eq!(attempt.admission_outcome(&recovered), expected);
    Ok(())
}
