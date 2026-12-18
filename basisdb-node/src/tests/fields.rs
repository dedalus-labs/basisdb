//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Typed field guards pass through admission, replication and public reads.

use anyhow::Result;
use basisdb_mvcc::{Decimal, Value};
use basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::path_segment::Step;
use basisdb_proto::generated::basisdb::kv::v1::{
    Compare, Op, PathSegment, PutOp, TxnRequest, compare,
};
use futures_util::StreamExt;

use super::cluster::Cluster;
use super::versioned::{ALL, range, txn};
use super::{until, wait_for_cluster_leader};
use crate::txn::admit;
use crate::value::{value_of, wire_value};

fn account(balance: i64) -> Value {
    Value::Map(std::collections::BTreeMap::from([("balance".to_owned(), Value::Int(balance))]))
}

fn put(key: &[u8], balance: i64) -> Op {
    typed_put(key, account(balance))
}

fn typed_put(key: &[u8], value: Value) -> Op {
    let put =
        PutOp { key: key.to_vec(), typed_value: wire_value(value).into(), ..Default::default() };
    Op { request: put.into(), ..Default::default() }
}

fn guard() -> Compare {
    Compare {
        key: b"a".to_vec(),
        target: compare::Target::TARGET_VALUE.into(),
        result: compare::Result::RESULT_GREATER.into(),
        path: vec![PathSegment {
            step: Some(Step::Key("balance".to_owned())),
            ..Default::default()
        }],
        typed_value: wire_value(Value::Int(9)).into(),
        ..Default::default()
    }
}

/// Every replica evaluates the same field guard, and typed events and reads
/// expose both sides of a transfer only when the success branch applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn field_guard_replicates_the_selected_transfer_branch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start(dir.path(), 1 << 20).await?;
    verify_transfer(&cluster).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn field_guard_replicates_on_sorted_runs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cluster = Cluster::start_runs(dir.path(), &[]).await?;
    verify_transfer(&cluster).await
}

async fn verify_transfer(cluster: &Cluster) -> Result<()> {
    txn(
        cluster,
        &ALL,
        TxnRequest { success: vec![put(b"a", 25), put(b"b", 5)], ..Default::default() },
    )
    .await?;
    let mut watch = cluster.apis[0]
        .watch_from(basisdb_proto::generated::basisdb::kv::v1::WatchRequest {
            key: b"a".to_vec(),
            start_revision: 1,
            ..Default::default()
        })
        .await?;
    let event =
        tokio::time::timeout(std::time::Duration::from_secs(5), watch.next()).await?.unwrap()?;
    assert_eq!(value_of(&event.events[0].kv.typed_value, &mut 0)?, account(25));
    let request = TxnRequest {
        compare: vec![Compare {
            typed_value: wire_value(Value::Decimal(Decimal::new("95".into(), 1)?)).into(),
            ..guard()
        }],
        success: vec![put(b"a", 15), put(b"b", 15)],
        ..Default::default()
    };
    let committed = txn(cluster, &ALL, request).await?;
    assert!(committed.succeeded);
    until(&cluster.runtimes.iter().map(AsRef::as_ref).collect::<Vec<_>>(), || async {
        Ok(cluster
            .states
            .iter()
            .all(|state| state.try_read().is_ok_and(|state| state.applied >= committed.revision)))
    })
    .await?;
    for api in &cluster.apis {
        for (key, expected) in [(b"a", 15), (b"b", 15)] {
            let response = api.range_at(range(key, b"", committed.revision)).await?;
            assert_eq!(value_of(&response.kvs[0].typed_value, &mut 0)?, account(expected));
        }
    }
    let rejected = txn(
        cluster,
        &ALL,
        TxnRequest {
            compare: vec![Compare { typed_value: wire_value(Value::Int(100)).into(), ..guard() }],
            success: vec![put(b"a", -85)],
            ..Default::default()
        },
    )
    .await?;
    assert!(!rejected.succeeded);
    verify_decimal_round_trip(cluster).await
}

async fn verify_decimal_round_trip(cluster: &Cluster) -> Result<()> {
    use basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::op_result::Response;
    use basisdb_proto::generated::basisdb::kv::v1::WatchRequest;

    let value = Value::List(vec![Value::Decimal(Decimal::new("1500".into(), 2)?)]);
    let saved = txn(
        cluster,
        &ALL,
        TxnRequest { success: vec![typed_put(b"decimal", value.clone())], ..Default::default() },
    )
    .await?;
    let leader = wait_for_cluster_leader(&cluster.runtimes, &ALL).await?;
    let api = &cluster.apis[leader];
    let mut watch = api
        .watch_from(WatchRequest {
            key: b"decimal".to_vec(),
            start_revision: saved.revision,
            ..Default::default()
        })
        .await?;
    let event =
        tokio::time::timeout(std::time::Duration::from_secs(5), watch.next()).await?.unwrap()?;
    assert_eq!(value_of(&event.events[0].kv.typed_value, &mut 0)?, value);
    let stored = api.range_at(range(b"decimal", b"", saved.revision)).await?;
    assert_eq!(value_of(&stored.kvs[0].typed_value, &mut 0)?, value);

    let unordered = Compare {
        key: b"decimal".to_vec(),
        path: Vec::new(),
        result: compare::Result::RESULT_LESS.into(),
        typed_value: wire_value(value.clone()).into(),
        ..guard()
    };
    let refused = txn(
        cluster,
        &ALL,
        TxnRequest {
            compare: vec![
                Compare { typed_value: wire_value(Value::Int(100)).into(), ..guard() },
                unordered,
            ],
            success: vec![typed_put(b"success", Value::Null)],
            failure: vec![typed_put(b"failure", Value::Null)],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    let refused = refused.downcast::<connectrpc::ConnectError>()?;
    assert_eq!(refused.code, connectrpc::ErrorCode::InvalidArgument);
    assert!(refused.to_string().contains("a list against a list"));
    for key in [b"success", b"failure"] {
        assert_eq!(api.range_at(range(key, b"", 0)).await?.kvs, Vec::new());
    }

    let replace = PutOp {
        key: b"decimal".to_vec(),
        typed_value: wire_value(Value::Null).into(),
        prev_kv: true,
        ..Default::default()
    };
    let response = txn(
        cluster,
        &ALL,
        TxnRequest {
            success: vec![Op { request: replace.into(), ..Default::default() }],
            ..Default::default()
        },
    )
    .await?;
    let Some(Response::ResponsePut(put)) = &response.responses[0].response else {
        anyhow::bail!("expected a put response")
    };
    assert_eq!(value_of(&put.prev_kv.typed_value, &mut 0)?, value);
    Ok(())
}

/// Paths and typed operands cannot silently change metadata comparisons,
/// and old byte-only requests retain their original representation.
#[test]
fn field_guard_admission_rejects_ambiguous_inputs() {
    let mut compare = guard();
    compare.target = compare::Target::TARGET_MOD.into();
    assert!(admit(&TxnRequest { compare: vec![compare], ..Default::default() }).is_err());
    let mut compare = guard();
    compare.path = vec![PathSegment::default()];
    assert!(admit(&TxnRequest { compare: vec![compare], ..Default::default() }).is_err());
    let request =
        TxnRequest { success: vec![super::versioned::put(b"a", b"bytes")], ..Default::default() };
    let (command, _) = admit(&request).unwrap();
    assert!(
        matches!(&command.txn.success[0], basisdb_mvcc::Op::Put { value: Value::Bytes(value), .. } if value == b"bytes")
    );
}

/// Every typed kind survives conversion, and admission refuses malformed or
/// oversized operands before a replicated command is created.
#[test]
fn typed_values_preserve_kinds_and_enforce_limits() -> Result<()> {
    use basisdb_mvcc::OrderedF64;
    use basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::compare::TargetUnion;
    use basisdb_proto::generated::basisdb::kv::v1::__buffa::oneof::typed_value::Kind;
    use basisdb_proto::generated::basisdb::kv::v1::{DecimalValue, TypedValue};

    for value in [
        Value::Null,
        Value::Bool(false),
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Float(OrderedF64::new(-0.0)),
        Value::Decimal(Decimal::new("-100".into(), 2)?),
        Value::Float(OrderedF64::new(f64::NAN)),
        Value::Str("hello".to_owned()),
        Value::Bytes(vec![0, 255]),
        Value::List(vec![account(10)]),
        account(25),
    ] {
        let wire = wire_value(value.clone());
        assert_eq!(value_of(&wire, &mut 0)?, value);
    }
    assert!(value_of(&TypedValue::default(), &mut 0).is_err());
    assert!(value_of(&wire_value(Value::Bytes(vec![0; 65536])), &mut 0).is_err());
    let malformed = TypedValue {
        kind: Some(Kind::DecimalValue(Box::new(DecimalValue {
            coefficient: "1.00".to_owned(),
            ..Default::default()
        }))),
        ..Default::default()
    };
    assert!(value_of(&malformed, &mut 0).is_err());
    let too_large = Value::Decimal(Decimal::new("1".repeat(65536 - 7), 0)?);
    assert!(value_of(&wire_value(too_large), &mut 0).is_err());
    let largest = Value::Decimal(Decimal::new("1".repeat(65536 - 8), 0)?);
    let mut size = 0;
    assert_eq!(value_of(&wire_value(largest.clone()), &mut size)?, largest);
    assert_eq!(size, 65536);
    let mut deep = Value::Null;
    for _ in 0..66 {
        deep = Value::List(vec![deep]);
    }
    assert!(value_of(&wire_value(deep), &mut 0).is_err());
    let mut compare = guard();
    compare.target_union = Some(TargetUnion::Value(vec![]));
    assert!(admit(&TxnRequest { compare: vec![compare], ..Default::default() }).is_err());
    let mut compare = guard();
    compare.path =
        vec![PathSegment { step: Some(Step::Key("x".to_owned())), ..Default::default() }; 65];
    assert!(admit(&TxnRequest { compare: vec![compare], ..Default::default() }).is_err());
    Ok(())
}
