//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use basisdb_mvcc::value::MAX_DEPTH;
use basisdb_mvcc::{Compare, CompareResult, MAX_STORE_KEY_BYTES, MAX_VALUE_BYTES, Value};

use super::*;

fn put(key: &[u8], value: Value) -> Op {
    Op::Put { key: key.to_vec(), value }
}

fn admit(success: Vec<Op>) -> Result<WriteBatch, KvError> {
    WriteBatch::try_from(Txn { success, ..Txn::default() })
}

#[test]
fn sql_batches_cannot_escape_their_range_or_change_the_failure_branch() {
    let row = put(b"sql/row", Value::Null);
    for success in [
        vec![put(b"admin/", Value::Null)],
        vec![row.clone(), row.clone()],
        vec![Op::DeleteRange { keys: (Included(b"sql/a".to_vec()), Excluded(b"sql1".to_vec())) }],
        vec![Op::DeleteRange { keys: (Included(b"sql/b".to_vec()), Excluded(b"sql/a".to_vec())) }],
        vec![row.clone(), Op::DeleteRange { keys: keys::all() }],
    ] {
        assert!(matches!(admit(success), Err(KvError::Internal(_))));
    }
    let failure = Txn { failure: vec![row], ..Txn::default() };
    assert!(matches!(WriteBatch::try_from(failure), Err(KvError::Internal(_))));
    let compare = Compare {
        keys: keys::all(),
        target: Target::Value(Value::Null),
        result: CompareResult::Equal,
    };
    let invalid = Txn { compares: vec![compare], ..Txn::default() };
    assert!(matches!(WriteBatch::try_from(invalid), Err(KvError::Internal(_))));
}

#[test]
fn size_charges_distinguish_stored_payload_from_value_overhead() -> Result<(), KvError> {
    let mut key = keys::PREFIX.to_vec();
    key.resize(MAX_STORE_KEY_BYTES, 0);
    let body = MAX_VALUE_BYTES - 16 - "text".len();
    let map = |len| Value::Map([("text".into(), Value::Bytes(vec![1; len]))].into());
    let batch = admit(vec![put(&key, map(body))])?;
    assert_eq!(batch.put_bytes(), key.len() + "text".len() + body);
    assert!(matches!(admit(vec![put(&key, map(body + 1))]), Err(KvError::Limit(_))));
    key.push(1);
    assert!(matches!(admit(vec![put(&key, Value::Null)]), Err(KvError::Limit(_))));
    Ok(())
}

#[test]
fn value_depth_and_edit_count_are_bounded_independently_of_encoding() -> Result<(), KvError> {
    let deep = (0..MAX_DEPTH).fold(Value::Null, |child, _| Value::List(vec![child]));
    admit(vec![put(b"sql/a", deep.clone())])?;
    let deeper = Value::List(vec![deep]);
    assert!(matches!(admit(vec![put(b"sql/a", deeper)]), Err(KvError::Limit(_))));
    let edits = (0..=MAX_ITEMS)
        .map(|i| put(&[keys::PREFIX, &i.to_be_bytes()].concat(), Value::Null))
        .collect();
    assert!(matches!(admit(edits), Err(KvError::Limit(_))));
    Ok(())
}

/// Even a small write must account for the entire read set before proposing.
#[test]
fn revision_predicates_count_toward_the_encoded_limit() {
    let mut key = keys::PREFIX.to_vec();
    key.resize(MAX_STORE_KEY_BYTES, 0);
    let compare =
        Compare { keys: keys::single(key), target: Target::Mod(0), result: CompareResult::Equal };
    let txn = Txn {
        compares: vec![compare; MAX_BATCH_BYTES / (2 * MAX_STORE_KEY_BYTES) + 1],
        success: vec![put(b"sql/a", Value::Null)],
        failure: vec![],
    };
    assert!(matches!(WriteBatch::try_from(txn), Err(KvError::Limit(_))));
}

/// A guarded change names one distinct key. Long keys must not consume
/// three copies of that key in the replicated representation.
#[test]
fn guarded_edits_share_each_key_with_its_revision_check() -> Result<(), KvError> {
    let mut txn = Txn::default();
    for n in 0..4096usize {
        let mut key = [keys::PREFIX, &n.to_be_bytes()].concat();
        key.resize(1024, 1);
        txn.compares.push(Compare {
            keys: keys::single(key.clone()),
            target: Target::Mod(if n.is_multiple_of(2) { 0 } else { 14 }),
            result: CompareResult::Equal,
        });
        let change = if n.is_multiple_of(2) {
            put(&key, Value::Null)
        } else {
            Op::DeleteRange { keys: keys::single(key) }
        };
        txn.success.push(change);
    }
    let size = postcard::experimental::serialized_size(&txn)
        .map_err(|e| KvError::Internal(e.to_string()))?;
    assert!(size > MAX_BATCH_BYTES);
    let writes = WriteBatch::try_from(txn.clone())?.into_writes();
    let bytes = postcard::to_stdvec(&writes).map_err(|e| KvError::Internal(e.to_string()))?;
    assert!(bytes.len() <= MAX_BATCH_BYTES);
    let decoded: basisdb_mvcc::txn::WriteSet =
        postcard::from_bytes(&bytes).map_err(|e| KvError::Internal(e.to_string()))?;
    assert_eq!(decoded.into_txn(), txn);
    Ok(())
}
