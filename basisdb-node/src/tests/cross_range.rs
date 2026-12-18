//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::sync::Arc;

use anyhow::{Context, Result};
use basisdb_mvcc::admission::Attempt;
use basisdb_proto::generated::basisdb::kv::v1::{
    Compare, TxnRequest, TxnResponse, WatchRequest, compare, transaction_status_response::State,
};
use futures_util::StreamExt;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::time::{Duration, timeout};

use crate::command::{KvApplyResult, KvCommand};
use crate::cross_range::{self, participant};
use crate::range::{RangeId, Ranges};
use crate::service::{KvApi, kv_app};
use crate::transport::{RangeAnswer, RangeCall};

use super::cluster::Cluster;
use super::group::Group;
use super::versioned::{put, range};
use super::{post_json, test_config, wait_for_runtime_leader};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transaction_range_and_watch_share_one_revision() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = test_config(dir.path());
    config.split_keys = vec![b"m".to_vec()];
    config.time = crate::TimeConfig::Local;
    config.snapshot_entries = 4;
    let (ranges, _, _) = Ranges::open_first(&config).await?;
    let api = Arc::new(KvApi::new(ranges.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(axum::serve(listener, kv_app(api.clone())).into_future());
    let mut drivers = Vec::new();
    for range in ranges.iter() {
        drivers.push(tokio::spawn(range.runtime.clone().run()));
        wait_for_runtime_leader(&range.runtime).await?;
    }
    let (status, body) = post_json(addr, "RegisterSession", "{}")?;
    assert_eq!(status, 200, "{body}");
    let session: serde_json::Value = serde_json::from_str(&body)?;
    let request = json!({
        "clientId": session["clientId"],
        "sequence": "1",
        "success": [
            {"requestPut": {"key": "YQ==", "value": "bGVmdA=="}},
            {"requestPut": {"key": "eg==", "value": "cmlnaHQ="}}
        ]
    })
    .to_string();
    let (status, body) = post_json(addr, "Txn", &request)?;
    assert_eq!(status, 200, "{body}");
    let write: TxnResponse = serde_json::from_str(&body)?;
    assert!(write.succeeded);
    assert_eq!(2, write.responses.len());
    assert_eq!((200, body), post_json(addr, "Txn", &request)?);

    let earlier = api.range_at(range(b"a", b"\0", write.revision - 1)).await?;
    assert_eq!(earlier.kvs.len(), 0);
    let now = api.range_at(range(b"a", b"\0", 0)).await?;
    assert_eq!(2, now.kvs.len());
    assert!(now.kvs.iter().all(|key| key.mod_revision == write.revision));
    let mut updates = api
        .watch_from(WatchRequest {
            key: b"a".to_vec(),
            range_end: b"\0".to_vec(),
            start_revision: write.revision,
            ..Default::default()
        })
        .await?;
    let update = timeout(Duration::from_secs(5), updates.next()).await?.transpose()?.unwrap();
    assert_eq!(write.revision, update.revision);
    assert_eq!(2, update.events.len());
    drop(updates);
    server.abort();
    let _ = server.await;
    for range in ranges.iter() {
        range.runtime.stop();
    }
    for driver in drivers {
        driver.await??;
    }
    ranges.shutdown(&config).await?;
    drop(api);
    drop(ranges);

    let (ranges, _, _) = Ranges::open_first(&config).await?;
    let api = KvApi::new(ranges.clone());
    let mut drivers = Vec::new();
    for range in ranges.iter() {
        drivers.push(tokio::spawn(range.runtime.clone().run()));
        wait_for_runtime_leader(&range.runtime).await?;
    }
    let restarted = api.range_at(range(b"a", b"\0", write.revision)).await?;
    assert_eq!(now.kvs, restarted.kvs);
    for range in ranges.iter() {
        range.runtime.stop();
    }
    for driver in drivers {
        driver.await??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounds_and_peer_calls_survive_participant_leader_loss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_timestamped(dir.path()).await?;
    let nodes = [0, 1, 2];
    let runtimes = |range| {
        cluster
            .apis
            .iter()
            .map(|api| api.ranges.get(RangeId(range)).unwrap().runtime.clone())
            .collect::<Vec<_>>()
    };
    let left = runtimes(1);
    let right = runtimes(2);
    let left_leader = Group::new(&left, &nodes).leader().await?;
    let right_leader = Group::new(&right, &nodes).leader().await?;
    let gateway = (0..3).find(|node| *node != left_leader && *node != right_leader).unwrap();
    let write = cluster.apis[gateway]
        .txn_apply(TxnRequest {
            success: vec![put(b"a", b"left"), put(b"z", b"right")],
            ..Default::default()
        })
        .await?;
    assert!(write.succeeded);
    let guarded = |key: &[u8]| {
        TxnRequest {
        compare: [b"a".as_slice(), b"z".as_slice()]
            .into_iter()
            .map(|key| Compare {
                key: key.to_vec(),
                result: compare::Result::RESULT_EQUAL.into(),
                target: compare::Target::TARGET_MOD.into(),
                target_union: Some(
                    basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::compare::TargetUnion::ModRevision(
                        write.revision,
                    ),
                ),
                ..Default::default()
            })
            .collect(),
        success: vec![put(key, b"guarded")],
        ..Default::default()
    }
    };
    let (first, second) = tokio::try_join!(
        cluster.apis[gateway].txn_apply(guarded(b"a")),
        cluster.apis[gateway].txn_apply(guarded(b"z")),
    )?;
    assert_ne!(
        first.succeeded, second.succeeded,
        "exactly one writer may validate the same cross-range snapshot"
    );
    cluster.kill(right_leader);
    let survivors: Vec<_> = nodes.into_iter().filter(|node| *node != right_leader).collect();
    Group::new(&left, &survivors).leader().await?;
    Group::new(&right, &survivors).leader().await?;
    let read = cluster.apis[gateway].range_at(range(b"a", b"\0", write.revision)).await?;
    assert_eq!(2, read.kvs.len());
    assert!(read.kvs.iter().all(|key| key.mod_revision == write.revision));
    let next = cluster.apis[gateway]
        .txn_apply(TxnRequest {
            success: vec![put(b"a", b"after"), put(b"z", b"after")],
            ..Default::default()
        })
        .await?;
    assert!(next.succeeded);
    assert!(next.revision > first.revision.max(second.revision));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_finishes_all_admitted_and_refuses_partial_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = test_config(dir.path());
    config.split_keys = vec![b"m".to_vec()];
    config.time = crate::TimeConfig::Local;
    let (ranges, _, _) = Ranges::open_first(&config).await?;
    let api = KvApi::new(ranges.clone());
    let recovery = tokio::spawn({
        let api = api.clone();
        async move { api.recover_cross_transactions().await }
    });
    let mut drivers = Vec::new();
    for range in ranges.iter() {
        drivers.push(tokio::spawn(range.runtime.clone().run()));
        wait_for_runtime_leader(&range.runtime).await?;
    }
    let home = ranges.first();
    let clock = home.runtime.clock.as_ref().unwrap();
    let KvApplyResult::RegisterSession(session) =
        home.runtime.propose(KvCommand::RegisterScopedSession { range: home.id.0 }).await?
    else {
        anyhow::bail!("expected registered session");
    };
    for (id, delivered) in [(1, 2), (2, 1), (3, 0)] {
        let request = TxnRequest {
            success: vec![put(b"a", b"left"), put(b"z", b"right")],
            ..Default::default()
        };
        let (txn, _) = crate::txn::admit(&request)?;
        let parts = cross_range::plan(&ranges, &txn)?;
        let attempt = Attempt {
            id,
            revision: clock.attempt(clock.snapshot()? + (150_000 << 11))?,
            participants: parts.keys().copied().collect(),
            fingerprint: [1; 32],
        };
        let reply = ranges
            .call(
                home,
                RangeCall::Claim {
                    client: session.client_id,
                    sequence: u64::try_from(id)?,
                    attempt: attempt.clone(),
                    replace: None,
                },
            )
            .await?;
        assert!(matches!(reply, RangeAnswer::SessionRequest(record) if !record.finished));
        for (&peer, part) in parts.iter().take(delivered) {
            let range = ranges.get(RangeId(peer.range)).unwrap();
            let reply = ranges
                .call(&range, RangeCall::Admit { attempt: attempt.clone(), part: part.clone() })
                .await?;
            assert!(matches!(
                reply,
                RangeAnswer::Admitted(basisdb_mvcc::admission::Vote::Admitted)
            ));
        }
        timeout(Duration::from_secs(5), async {
            loop {
                if home.state.read().await.cross.requests[&session.client_id].finished {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let read = api.range_at(range(b"a", b"\0", 0)).await?;
        assert_eq!(2, read.kvs.len());
        let rev = read.kvs[0].mod_revision;
        assert_eq!(rev, read.kvs[1].mod_revision);
        assert_eq!(delivered == 2, rev == attempt.revision);
        let token = ranges.transport().transaction_token(&attempt)?;
        let status = api.transaction_outcome(&token).await?;
        let expected = if delivered == 2 { State::STATE_COMMITTED } else { State::STATE_ABORTED };
        assert_eq!(status.state.as_known(), Some(expected));
        let late = ranges.get(RangeId(2)).unwrap();
        if delivered < 2 {
            let part = parts[&participant(late.id)].clone();
            let answer = late
                .runtime
                .propose_at(
                    KvCommand::Admit { attempt, participant: participant(late.id), part },
                    0,
                )
                .await?;
            assert!(matches!(
                answer,
                KvApplyResult::Admitted(basisdb_mvcc::admission::Vote::Refused(_))
            ));
        }
    }
    recovery.abort();
    for range in ranges.iter() {
        range.runtime.stop();
    }
    for driver in drivers {
        driver.await??;
    }
    Ok(())
}

/// Replace a follower after the initial entries have left the retained log.
/// Reads at the original timestamp must survive snapshot transfer and promotion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_during_replica_replacement() -> Result<()> {
    use crate::incarnation::{MemberId, Slot};
    use dedalus_raft::ConfigChange;
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_moving(dir.path()).await?;
    let voters = [0, 1, 2];
    let group = cluster.group(&voters);
    let leader = group.leader().await?;
    let api = &cluster.apis[leader];
    let txn = |balance: u8| TxnRequest {
        success: vec![put(b"a", &[balance]), put(b"z", &[100 - balance])],
        ..Default::default()
    };
    let initial = api.txn_apply(txn(50)).await?;
    for balance in 51..56 {
        assert!(api.txn_apply(txn(balance)).await?.succeeded);
    }
    let new = MemberId::first(Slot(3));
    let config = &cluster.configs[3];
    group
        .propose(KvCommand::SetPeer {
            slot: new.slot(),
            raft_addr: config.raft_addr,
            client_addr: config.client_addr,
            member: new,
        })
        .await?;
    let old = (leader + 1) % 3;
    let removed = cluster.runtimes[old].member().node();
    let move_replica = async {
        group
            .call(|i| group.runtime(i).change_membership(ConfigChange::AddLearner(new.node())))
            .await
            .context("adding learner")??;
        group
            .call(|i| {
                let group = &group;
                async move {
                    let runtime = group.runtime(i);
                    runtime.wait_until_caught_up(new.node()).await?;
                    let result =
                        runtime.change_membership(ConfigChange::AddVoter(new.node())).await;
                    if result
                        .as_ref()
                        .is_err_and(|err| err.code == connectrpc::ErrorCode::Unavailable)
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    result
                }
            })
            .await
            .context("promoting learner")??;
        group
            .call(|i| group.runtime(i).change_membership(ConfigChange::RemoveVoter(removed)))
            .await
            .context("removing old voter")??;
        anyhow::Ok(())
    };
    let transfers = async {
        for balance in 56..61 {
            let result = api.txn_apply(txn(balance)).await?;
            let read = api.range_at(range(b"a", b"zz", result.revision)).await?;
            assert_eq!(read.kvs.len(), 2);
            assert_eq!(u16::from(read.kvs[0].value[0]) + u16::from(read.kvs[1].value[0]), 100);
            assert!(read.kvs.iter().all(|kv| kv.mod_revision == result.revision));
        }
        anyhow::Ok(())
    };
    tokio::try_join!(move_replica, transfers)?;
    group
        .call(|i| group.runtime(i).transfer_leadership(new.node()))
        .await
        .context("transferring leadership")??;
    let remaining: Vec<_> = (0..4).filter(|n| *n != old).collect();
    assert_eq!(cluster.group(&remaining).leader().await?, 3);
    let historical = api.range_at(range(b"a", b"zz", initial.revision)).await?;
    assert_eq!(historical.kvs.len(), 2);
    assert!(historical.kvs.iter().all(|kv| kv.value == [50]));
    let after = api.txn_apply(txn(61)).await?;
    assert!(after.succeeded);
    assert!(after.revision > initial.revision);
    Ok(())
}

#[tokio::test]
async fn distributed_startup_requires_a_bounded_provider() -> Result<()> {
    use crate::clock::{Clock, ClockError};
    let dir = tempfile::tempdir()?;
    let mut config = test_config(dir.path());
    config.time = crate::TimeConfig::default();
    config.join = true;
    assert!(matches!(Clock::open(&config), Err(ClockError::LocalNeedsStandalone)));
    config.join = false;
    config.peers.insert(crate::Slot(2), "127.0.0.1:19092".parse()?);
    assert!(matches!(Clock::open(&config), Err(ClockError::LocalNeedsStandalone)));
    config.time = crate::TimeConfig::Loopback;
    assert!(Clock::open(&config)?.is_some());
    config.listen = "0.0.0.0".parse()?;
    assert!(matches!(Clock::open(&config), Err(ClockError::NonLoopback)));
    config.time =
        crate::TimeConfig::Ntp { address: "127.0.0.1:0".parse()?, max_uncertainty_us: 1000 };
    let error = crate::launch(config).await.unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ClockError>(),
        Some(ClockError::Provider { provider: "ntp", .. })
    ));
    Ok(())
}
