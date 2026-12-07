//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

pub use basisdb_core::json_update::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::txn::{KeyRef, Op, Response, ValuePatch};
    use crate::{Conflict, Events, Store, Txn, Value};

    fn txn(ops: Vec<Op>) -> Txn {
        Txn { success: ops, ..Txn::default() }
    }

    #[test]
    fn json_guard_and_patch_apply_together() -> Result<(), Conflict> {
        let store = Store::new();
        let head = b"head".to_vec();
        store.apply(
            1,
            txn(vec![Op::Put {
                key: head.clone(),
                value: Value::Bytes(
                    br#"{"last":"4","time":100,"opaque":123456789012345678901234567890}"#.to_vec(),
                ),
            }]),
            Events::Skip,
        )?;
        let update = Op::JsonUpdate {
            key: head.clone(),
            update: JsonUpdate {
                checks: vec![JsonCheck {
                    field: "last".into(),
                    value: br#""4""#.to_vec(),
                    allow_missing: false,
                }],
                counter: "last".into(),
                delta: 2,
                limit: None,
                maximum: Some(JsonMaximum { field: "time".into(), floor: 90 }),
                set: Vec::new(),
            },
        };
        let key = KeyRef { prefix: b"batch/".to_vec(), op: 0, offset: 0 };
        let write = Op::PutRefPatched {
            bytes: vec![0; 10],
            key: key.clone(),
            patch: ValuePatch { op: 0, at: 1 },
        };
        assert!(matches!(
            store.apply(2, txn(vec![update.clone(), write.clone(), write.clone()]), Events::Skip),
            Err(Conflict::DuplicateKey { .. })
        ));
        assert_eq!(store.applied(), 1);
        let committed = store.apply(3, txn(vec![update.clone(), write.clone()]), Events::Skip)?;
        assert_eq!(committed.responses[0], Response::JsonUpdate { counter: 6, maximum: Some(100) });
        assert!(matches!(
            store.apply(4, txn(vec![update, write]), Events::Skip),
            Err(Conflict::JsonGuardFailed { .. })
        ));
        let pin = store.pin(3).ok();
        let head = pin.as_ref().and_then(|snapshot| snapshot.get(&head)).map(|kv| kv.record.value);
        assert_eq!(
            head,
            Some(Value::Bytes(
                br#"{"last":"6","opaque":123456789012345678901234567890,"time":100}"#.to_vec()
            ))
        );
        let written =
            pin.and_then(|snapshot| snapshot.get(&key.encode(6))).map(|kv| kv.record.value);
        assert_eq!(written, Some(Value::Bytes([&[0][..], &100_u64.to_be_bytes(), &[0]].concat())));
        Ok(())
    }
}
