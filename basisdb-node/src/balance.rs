//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Leader balancing over round-scoped, authenticated observations.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use basisdb_proto::generated::basisdb::raft::v1::SignedBalance;
use connectrpc::ConnectError;
use dedalus_raft::{NodeId, Term};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

use crate::RaftKey;
use crate::incarnation::{MemberId, Slot};
use crate::load::LoadThresholds;
use crate::range::{Range, RangeId, Ranges};
use crate::runtime::Status;

const READ_DOMAIN: &[u8] = b"basisdb leader balance request v1\0";
const REPLY_DOMAIN: &[u8] = b"basisdb leader balance reply v1\0";
const PERIOD: Duration = Duration::from_secs(1);
const MAX_REPORT_AGE: Duration = Duration::from_secs(5);
const MOVE_COOLDOWN: Duration = Duration::from_secs(20);
const MEASUREMENT_WINDOW: Duration = Duration::from_secs(5);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(12);
const MAX_RANGES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Round {
    coordinator: NodeId,
    term: Term,
    sequence: u64,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct Transfer {
    range: RangeId,
    source: NodeId,
    source_term: Term,
    target: NodeId,
}

#[derive(Deserialize, Serialize)]
enum Action {
    Observe,
    Transfer(Transfer),
}

#[derive(Deserialize, Serialize)]
struct Request {
    round: Round,
    action: Action,
}

#[derive(Deserialize, Serialize)]
struct Replica {
    range: RangeId,
    member: NodeId,
    leader: Option<NodeId>,
    term: Term,
    voters: Vec<NodeId>,
    caught_up: bool,
    score: Option<f64>,
}

#[derive(Deserialize, Serialize)]
struct Reply {
    round: Round,
    member: NodeId,
    replicas: Vec<Replica>,
}

#[derive(Default)]
pub(crate) struct Challenge {
    offered: Option<(Round, Instant, bool)>,
}

impl Challenge {
    fn offer(&mut self, round: Round, now: Instant) -> bool {
        if self.offered.is_some_and(|(previous, _, _)| {
            (round.term, round.sequence) <= (previous.term, previous.sequence)
        }) {
            return false;
        }
        self.offered = Some((round, now, false));
        true
    }

    fn take(&mut self, round: Round, now: Instant) -> bool {
        if let Some((offered, at, taken)) = &mut self.offered
            && *offered == round
            && !*taken
            && now.duration_since(*at) <= MAX_REPORT_AGE
        {
            *taken = true;
            return true;
        }
        false
    }
}

fn signed(
    key: &RaftKey,
    domain: &[u8],
    value: &impl Serialize,
) -> Result<SignedBalance, ConnectError> {
    let body = postcard::to_stdvec(value)
        .map_err(|_| ConnectError::internal("encoding a balance message"))?;
    let mut signer = key.signer().ok_or_else(|| ConnectError::internal("missing Raft signer"))?;
    signer.update(domain);
    signer.update(&body);
    Ok(SignedBalance { body, signature: signer.finish(), ..Default::default() })
}

fn verified<T: DeserializeOwned>(
    key: &RaftKey,
    domain: &[u8],
    body: &[u8],
    signature: &str,
) -> Result<T, ConnectError> {
    let mut signer = key.signer().ok_or_else(|| ConnectError::internal("missing Raft signer"))?;
    signer.update(domain);
    signer.update(body);
    if !signer.verify(signature) {
        return Err(ConnectError::unauthenticated("invalid balance signature"));
    }
    postcard::from_bytes(body)
        .map_err(|_| ConnectError::invalid_argument("invalid balance message"))
}

fn coordinator(ranges: &Ranges) -> &Range {
    ranges.get(RangeId(0)).unwrap_or_else(|| ranges.first())
}

fn current(round: Round, status: &Status) -> bool {
    status.leader == Some(round.coordinator) && status.term == round.term
}

pub(crate) async fn receive(
    ranges: &Ranges,
    body: &[u8],
    signature: &str,
) -> Result<SignedBalance, ConnectError> {
    let transport = ranges.transport();
    let key = transport.balance_key();
    let Request { round, action } = verified(key, READ_DOMAIN, body, signature)?;
    let authority = coordinator(ranges);
    if !authority.runtime.config().balance_leaders
        || !current(round, &authority.runtime.status().borrow())
    {
        return Err(ConnectError::aborted("leader balancing has no matching coordinator"));
    }

    let replicas = match action {
        Action::Observe => {
            let mut challenge = crate::runtime::lock_std(&transport.balance_challenge);
            if !challenge.offer(round, Instant::now()) {
                return Err(ConnectError::aborted("balance round has already been observed"));
            }
            observe(ranges)?
        }
        Action::Transfer(transfer) => {
            if !crate::runtime::lock_std(&transport.balance_challenge).take(round, Instant::now()) {
                return Err(ConnectError::aborted("balance round is stale or already spent"));
            }
            transfer_local(ranges, round, transfer).await?;
            Vec::new()
        }
    };
    signed(key, REPLY_DOMAIN, &Reply { round, member: authority.runtime.member().node(), replicas })
}

fn observe(ranges: &Ranges) -> Result<Vec<Replica>, ConnectError> {
    ranges
        .iter()
        .take(MAX_RANGES + 1)
        .enumerate()
        .map(|(index, range)| {
            if index == MAX_RANGES {
                return Err(ConnectError::resource_exhausted(
                    "balance observation has too many ranges",
                ));
            }
            let member = range.runtime.member().node();
            let status = range.runtime.status().borrow().clone();
            let limits = range.runtime.config().load_thresholds;
            let score = if status.leader == Some(member) && status.role == "leader" {
                range.runtime.load_report(&range.span).map(|load| {
                    normalize(load.requests_per_second, load.cpu_seconds_per_second, limits)
                })
            } else {
                None
            };
            Ok(Replica {
                range: range.id,
                member,
                leader: status.leader,
                term: status.term,
                voters: status.configuration.voters().collect(),
                caught_up: !status.configuration.is_joint() && status.applied >= status.commit,
                score,
            })
        })
        .collect()
}

fn normalize(requests: f64, cpu: f64, limits: LoadThresholds) -> f64 {
    let requests = limits.requests_per_second.map_or(0.0, |limit| requests / limit);
    let cpu = limits.cpu_seconds_per_second.map_or(0.0, |limit| cpu / limit);
    requests.max(cpu)
}

async fn transfer_local(
    ranges: &Ranges,
    round: Round,
    movement: Transfer,
) -> Result<(), ConnectError> {
    let runtime = &ranges
        .get(movement.range)
        .filter(|range| range.id != RangeId(0))
        .ok_or_else(|| ConnectError::not_found("range is not hosted on this node"))?
        .runtime;
    if runtime.member().node() != movement.source
        || !current(round, &coordinator(ranges).runtime.status().borrow())
    {
        return Err(ConnectError::aborted("balance decision has stale membership or authority"));
    }
    runtime.transfer_leadership_in_term(movement.target, movement.source_term).await?;
    Ok(())
}

async fn exchange(
    ranges: &Ranges,
    node: NodeId,
    round: Round,
    action: Action,
) -> Result<Vec<Replica>, ConnectError> {
    let transport = ranges.transport();
    let key = transport.balance_key();
    let message = signed(key, READ_DOMAIN, &Request { round, action })?;
    let response = transport.balance(node, message).await?;
    let reply: Reply = verified(key, REPLY_DOMAIN, &response.body, &response.signature)?;
    if reply.round != round || reply.member != node {
        return Err(ConnectError::aborted("balance observation names a different round or slot"));
    }
    Ok(reply.replicas)
}

#[derive(Clone, Copy)]
struct RecentMove {
    at: Instant,
    score: f64,
}

fn choose(
    roster: &BTreeSet<Slot>,
    expected: &BTreeSet<RangeId>,
    observations: &[Replica],
    recent: &BTreeMap<RangeId, RecentMove>,
    now: Instant,
) -> Option<(Transfer, f64)> {
    let mut nodes: BTreeMap<_, _> = roster.iter().map(|&slot| (slot, 0.0)).collect();
    let mut leaders = BTreeMap::new();
    let mut replicas = BTreeMap::<_, Vec<_>>::new();
    for replica in observations {
        replicas.entry(replica.range).or_default().push(replica);
        let Some(score) = replica.score else { continue };
        if !score.is_finite()
            || score < 0.0
            || replica.leader != Some(replica.member)
            || !replica.voters.contains(&replica.member)
            || leaders.insert(replica.range, replica).is_some()
        {
            return None;
        }
        let rack = nodes.get_mut(&MemberId::from(replica.member).slot())?;
        let settling = recent
            .get(&replica.range)
            .filter(|entry| now.duration_since(entry.at) < MEASUREMENT_WINDOW);
        *rack += settling.map_or(score, |entry| score.max(entry.score));
    }
    if !leaders.keys().eq(expected) {
        return None;
    }
    let count = u32::try_from(nodes.len()).ok()?;
    let mean = nodes.values().sum::<f64>() / f64::from(count);
    let mut best: Option<(f64, f64, Transfer, f64)> = None;
    for (&range, source) in &leaders {
        let source_slot = MemberId::from(source.member).slot();
        let source_load = nodes[&source_slot];
        let score = source.score?;
        if source_load <= 1.10 * mean || recent.contains_key(&range) || score == 0.0 {
            continue;
        }
        for target in replicas.get(&range)?.iter().filter(|peer| {
            peer.term == source.term
                && peer.leader == Some(source.member)
                && peer.member != source.member
                && peer.caught_up
                && source.voters == peer.voters
                && source.voters.contains(&peer.member)
        }) {
            let slot = MemberId::from(target.member).slot();
            let Some(&target_load) = nodes.get(&slot) else { continue };
            let benefit = source_load - (source_load - score).max(target_load + score);
            if benefit > 0.0
                && best.as_ref().is_none_or(|(current, load, _, _)| {
                    benefit.total_cmp(current).then_with(|| load.total_cmp(&target_load)).is_gt()
                })
            {
                best = Some((
                    benefit,
                    target_load,
                    Transfer {
                        range,
                        source: source.member,
                        source_term: source.term,
                        target: target.member,
                    },
                    score,
                ));
            }
        }
    }
    best.map(|(_, _, transfer, score)| (transfer, score))
}

/// Run one election-scoped coordinator with at most one action in each observation round.
pub(crate) async fn run(ranges: &Ranges) {
    let authority = &coordinator(ranges).runtime;
    if !authority.config().balance_leaders {
        std::future::pending::<()>().await;
        return;
    }
    let member = authority.member().node();
    let mut ticks = interval(PERIOD);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut recent = BTreeMap::new();
    let mut previous_term = 0;
    let mut sequence = 0_u64;
    loop {
        ticks.tick().await;
        let status = authority.status().borrow().clone();
        if status.role != "leader"
            || status.leader != Some(member)
            || status.configuration.is_joint()
        {
            continue;
        }
        if status.term != previous_term {
            previous_term = status.term;
            sequence = 0;
        }
        sequence = sequence.saturating_add(1);
        let round = Round { coordinator: member, term: status.term, sequence };
        let peers: Vec<_> = status.configuration.voters().collect();
        let expected = ranges.iter().map(|range| range.id).collect();
        let collect = async {
            futures_util::future::try_join_all(peers.iter().map(|&node| async move {
                if node == member {
                    observe(ranges)
                } else {
                    exchange(ranges, node, round, Action::Observe).await
                }
            }))
            .await
        };
        let Ok(Ok(observations)) = timeout(PERIOD, collect).await else { continue };
        if !current(round, &authority.status().borrow()) {
            continue;
        }
        let roster = peers.iter().map(|&peer| MemberId::from(peer).slot()).collect();
        let observations: Vec<_> = observations.into_iter().flatten().collect();
        let now = Instant::now();
        recent.retain(|_, entry: &mut RecentMove| now.duration_since(entry.at) < MOVE_COOLDOWN);
        if let Some((movement, score)) = choose(&roster, &expected, &observations, &recent, now) {
            recent.insert(movement.range, RecentMove { at: now, score });
            let result = timeout(TRANSFER_TIMEOUT, async {
                if movement.source == member {
                    transfer_local(ranges, round, movement).await
                } else {
                    exchange(ranges, movement.source, round, Action::Transfer(movement))
                        .await
                        .map(|_| ())
                }
            })
            .await
            .unwrap_or_else(|_| Err(ConnectError::unavailable("balance transfer timed out")));
            match result {
                Ok(()) => {
                    ranges.metrics().balanced_leader_transfer();
                    tracing::info!(range = %movement.range, target = movement.target.0, "balanced range leadership")
                }
                Err(error) => {
                    tracing::debug!(%error, range = %movement.range, "leadership transfer was not confirmed")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(slot: u32) -> NodeId {
        MemberId::first(Slot(slot)).node()
    }

    #[test]
    fn balance_round_is_single_use_and_expires() {
        let now = Instant::now();
        let round = Round { coordinator: node(1), term: 7, sequence: 8 };
        let newer = Round { sequence: 9, ..round };
        let mut challenge = Challenge::default();
        assert!(challenge.offer(round, now));
        assert!(!challenge.offer(round, now));
        assert!(challenge.take(round, now));
        assert!(!challenge.take(round, now));
        assert!(challenge.offer(newer, now));
        assert!(!challenge.offer(round, now));
        assert!(!challenge.take(newer, now + MAX_REPORT_AGE + PERIOD));
    }

    #[test]
    fn leader_balance_respects_report_coverage_and_cooldown() {
        let at = Instant::now();
        let voters = vec![node(1), node(2), node(3)];
        let replica = |range, member, term, score| Replica {
            range: RangeId(range),
            member,
            leader: Some(node(1)),
            term,
            voters: voters.clone(),
            caught_up: true,
            score,
        };
        let observations = [
            replica(1, node(1), 4, Some(5.0)),
            replica(2, node(1), 4, Some(5.0)),
            replica(2, node(2), 4, None),
            replica(1, node(3), 3, None),
        ];
        let roster = BTreeSet::from([Slot(1), Slot(2), Slot(3)]);
        let expected = BTreeSet::from([RangeId(1), RangeId(2)]);
        let recent = BTreeMap::new();
        let (movement, score) = choose(&roster, &expected, &observations, &recent, at).unwrap();
        assert_eq!(movement.range, RangeId(2));
        assert_eq!(movement.target, node(2));
        let recent = BTreeMap::from([(movement.range, RecentMove { at, score })]);
        assert!(choose(&roster, &expected, &observations, &recent, at).is_none());
        assert!(choose(&roster, &expected, &observations[..1], &BTreeMap::new(), at).is_none());
    }
}
