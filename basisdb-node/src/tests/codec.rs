//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The binary formats of log entries and snapshots.

use std::ops::Bound;

use anyhow::{Result, bail};
use basisdb_mvcc::{Compare, CompareResult, Decimal, Mutation, Op, OrderedF64, Target, Txn, Value};
use dedalus_raft::{RaftNode, SnapshotMeta};

use super::{entry, put_command, registered_client};
use crate::command::{KvApplyResult, KvCommand, KvEntry, KvState};
use crate::incarnation::{MemberId, Slot};
use crate::txn::{Report, TxnCommand};

const ENTRIES: u64 = 200;
const SPLIT: u64 = 120;

fn document(include_decimal: bool) -> Value {
    let fields = [
        ("null", Value::Null),
        ("bool", Value::Bool(true)),
        ("int", Value::Int(-7)),
        ("float", Value::Float(OrderedF64::new(-0.0))),
        ("str", Value::Str("é\n\"".to_owned())),
        ("list", Value::List(vec![Value::Bytes(vec![0, 255])])),
    ];
    let mut fields: std::collections::BTreeMap<_, _> =
        fields.into_iter().map(|(name, value)| (name.to_owned(), value)).collect();
    if include_decimal {
        fields.insert("decimal".into(), Value::Decimal(Decimal::new("100".into(), 2).unwrap()));
    }
    Value::Map(fields)
}

/// The `n`th entry of a history that exercises every op, compare and mutation.
fn command(client_id: u64, n: u64) -> KvCommand {
    let key = format!("k/{:03}", n % 17).into_bytes();
    let all = (Bound::Included(b"k/".to_vec()), Bound::Excluded(b"k0".to_vec()));
    let ops = match n % 5 {
        0 => vec![Op::Put { key: key.clone(), value: document(n.is_multiple_of(4)) }],
        1 => vec![Op::Atomic { key: key.clone(), mutation: Mutation::Add, param: vec![1; 8] }],
        2 => vec![Op::DeleteRange { keys: (Bound::Included(key.clone()), Bound::Unbounded) }],
        3 => vec![Op::Range { keys: all.clone(), limit: 3 }],
        _ => vec![Op::Put { key: key.clone(), value: Value::Bytes(vec![u8::MAX; 64]) }],
    };
    let target = if n.is_multiple_of(2) {
        Target::Field {
            path: vec![basisdb_mvcc::PathSeg::Key("int".to_owned())],
            value: Value::Int(-8),
        }
    } else {
        Target::Mod(n / 2)
    };
    let compare = Compare { keys: all, target, result: CompareResult::Greater };
    let txn = Txn { compares: vec![compare], success: ops.clone(), failure: ops };
    let reports = vec![Report::default(); txn.success.len()];
    let txn = TxnCommand { txn, success: reports.clone(), failure: reports };
    match n % 4 {
        0 => KvCommand::TxnSpec07 { client_id, sequence: n, txn },
        1 => KvCommand::Txn { client_id: 0, sequence: 0, txn },
        2 => put_command(client_id, n, false),
        _ => KvCommand::Ingest {
            client_id,
            sequence: n,
            table: "docs".to_owned(),
            lines: vec![format!("{{\"n\":{n}}}")],
        },
    }
}

fn snapshot_bytes(dir: &std::path::Path, meta: &SnapshotMeta, state: &KvState) -> Result<Vec<u8>> {
    let image = crate::snapshot::Image::new(meta.clone(), state)?;
    let written = crate::snapshot::write_temp(dir, &image)?;
    crate::snapshot::place(dir, &written)?;
    Ok(fs_err::read(dir.join("current"))?)
}

fn meta() -> SnapshotMeta {
    let voter = MemberId::first(Slot(0)).node();
    RaftNode::new(crate::raft_config(Slot(0)), &[voter]).snapshot_meta().clone()
}

/// The invariant: every entry decodes to what was encoded, and a replica
/// restored from a snapshot holds exactly the state of one that applied the
/// whole log. The witness is a 200-entry history of every op, compare,
/// mutation and session kind: each entry re-encodes to its own bytes, and a
/// state restored from a snapshot at entry 120 and then fed the rest writes
/// a snapshot byte for byte equal to the one the full replay writes.
#[tokio::test]
async fn invariant_binary_formats_round_trip_to_identical_replicas() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut full = KvState::new();
    let client_id = registered_client(&mut full, 1).await?;
    let mut restored: Option<KvState> = None;
    for n in 2..=ENTRIES {
        let encoded = postcard::to_stdvec(&entry(command(client_id, n)))?;
        let decoded: KvEntry = postcard::from_bytes(&encoded)?;
        assert_eq!(encoded, postcard::to_stdvec(&decoded)?, "entry {n} did not round-trip");
        let _ = full.apply(n, decoded.clone()).await;
        if let Some(state) = &mut restored {
            let _ = state.apply(n, decoded).await;
        }
        if n == SPLIT {
            snapshot_bytes(&dir.path().join("split"), &meta(), &full)?;
            let Some((_, state)) = crate::snapshot::read(&dir.path().join("split"))? else {
                bail!("the snapshot at entry {SPLIT} was not written");
            };
            restored = Some(state);
        }
    }
    let Some(restored) = restored else { bail!("no replica was restored") };
    let replayed = snapshot_bytes(&dir.path().join("full"), &meta(), &full)?;
    let rebuilt = snapshot_bytes(&dir.path().join("rebuilt"), &meta(), &restored)?;
    assert!(full.store.bytes() > 0, "the history wrote no key");
    assert_eq!(replayed, rebuilt, "the restored replica diverged");
    Ok(())
}

/// A command emitted under the original rules keeps its branch through replay and retry.
#[tokio::test]
async fn legacy_txn_replay_preserves_branch() -> Result<()> {
    let mut state = KvState::new();
    let client_id = registered_client(&mut state, 1).await?;
    let nan = Value::Float(OrderedF64::new(-f64::NAN));
    let seed = TxnCommand {
        txn: Txn {
            success: vec![Op::Put { key: b"n".to_vec(), value: nan.clone() }],
            ..Default::default()
        },
        success: vec![Report::default()],
        failure: Vec::new(),
    };
    state.apply(2, entry(KvCommand::Txn { client_id: 0, sequence: 0, txn: seed })).await?;
    let txn = TxnCommand {
        txn: Txn {
            compares: vec![Compare {
                keys: (Bound::Included(b"n".to_vec()), Bound::Included(b"n".to_vec())),
                target: Target::Value(Value::Int(0)),
                result: CompareResult::Less,
            }],
            success: vec![Op::Put { key: b"legacy".to_vec(), value: Value::Bool(true) }],
            failure: vec![Op::Put { key: b"new".to_vec(), value: Value::Bool(true) }],
        },
        success: vec![Report::default()],
        failure: vec![Report::default()],
    };
    let bytes =
        postcard::to_stdvec(&entry(KvCommand::Txn { client_id, sequence: 1, txn: txn.clone() }))?;
    assert_eq!(bytes[1], 5, "the existing command tag must stay fixed");
    let KvApplyResult::Txn(legacy) = state.apply(3, postcard::from_bytes(&bytes)?).await? else {
        bail!("expected a transaction result");
    };
    assert!(legacy.succeeded);

    let dir = tempfile::tempdir()?;
    snapshot_bytes(dir.path(), &meta(), &state)?;
    let Some((_, mut state)) = crate::snapshot::read(dir.path())? else {
        bail!("expected an old-format snapshot");
    };
    let retry = KvCommand::TxnSpec07 { client_id, sequence: 1, txn: txn.clone() };
    let KvApplyResult::Txn(cached) = state.apply(4, entry(retry)).await? else {
        bail!("expected a cached transaction result");
    };
    assert_eq!(cached, legacy);
    assert!(state.store.get(b"new", 3)?.is_none());

    let next = KvCommand::TxnSpec07 { client_id, sequence: 2, txn };
    let KvApplyResult::Txn(applied) = state.apply(5, entry(next)).await? else {
        bail!("expected a transaction result");
    };
    assert!(!applied.succeeded);
    assert!(state.store.get(b"legacy", 5)?.is_some());
    assert!(state.store.get(b"new", 5)?.is_some());
    Ok(())
}

#[test]
fn postcard_document_tags_only_append() -> Result<()> {
    let original = [
        Value::Null,
        Value::Bool(true),
        Value::Int(-7),
        Value::Float(OrderedF64::new(-0.0)),
        Value::Str("x".into()),
        Value::Bytes(vec![255]),
        Value::List(vec![Value::Null]),
        Value::Map(std::collections::BTreeMap::new()),
    ];
    let goldens: [&[u8]; 8] = [
        &[0],
        &[1, 1],
        &[2, 13],
        &[3, 0, 0, 0, 0, 0, 0, 0, 128],
        &[4, 1, b'x'],
        &[5, 1, 255],
        &[6, 1, 0],
        &[7, 0],
    ];
    for (value, bytes) in original.into_iter().zip(goldens) {
        assert_eq!(postcard::to_stdvec(&value)?, bytes);
        assert_eq!(postcard::from_bytes::<Value>(bytes)?, value);
    }
    let decimal = Value::Decimal(Decimal::new("100".into(), 2)?);
    let bytes = postcard::to_stdvec(&decimal)?;
    assert_eq!(bytes, [8, 3, b'1', b'0', b'0', 4]);
    assert_eq!(postcard::from_bytes::<Value>(&bytes)?, decimal);
    assert!(postcard::from_bytes::<Value>(&[8, 1, b'x', 0]).is_err());
    Ok(())
}
