//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Cloneable read handles and the applier's exclusive write handle.

use std::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use basisdb_mvcc::{Event, Exported, KeyRange, KeyValue, Page, Pin, Store, Version};
use basisdb_storage::{Engine, EnginePin, Error, Reader, Snapshot, Span};
use connectrpc::ConnectError;

use crate::command::storage_error;

#[derive(Clone)]
pub(crate) enum StoreHandle<R> {
    Memory(Arc<Store>),
    Runs(R),
}

pub(crate) type ReadStore = StoreHandle<Reader>;
pub(crate) type WriteStore<'a> = StoreHandle<&'a mut Engine>;

// The reader is absent from the snapshot wire format. Boot binds a run
// checkpoint to its engine before publishing the restored state.
impl Default for ReadStore {
    fn default() -> Self {
        Self::Memory(Arc::default())
    }
}

pub(crate) enum ReadPin<'a> {
    Memory(Pin<'a>),
    Runs(EnginePin),
}

impl ReadStore {
    /// Bind the applier's writer before advancing the state machine. A reader
    /// left over from a different replica or a previous open cannot serve it.
    pub(crate) fn writer<'a>(
        &self,
        engine: Option<&'a mut Engine>,
    ) -> Result<WriteStore<'a>, Error> {
        match (self, engine) {
            (Self::Memory(store), None) => Ok(WriteStore::Memory(store.clone())),
            (Self::Runs(reader), Some(engine)) if reader.belongs_to(engine) => {
                Ok(WriteStore::Runs(engine))
            }
            _ => Err(Error::WriterMismatch),
        }
    }

    pub(crate) fn applied(&self) -> Version {
        match self {
            Self::Memory(store) => store.applied(),
            Self::Runs(store) => store.applied(),
        }
    }

    pub(crate) fn watermark(&self) -> Version {
        match self {
            Self::Memory(store) => store.watermark(),
            Self::Runs(store) => store.watermark(),
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        match self {
            Self::Memory(store) => store.bytes(),
            Self::Runs(store) => store.bytes(),
        }
    }

    pub(crate) fn pin(&self, at: Version) -> Result<ReadPin<'_>, Error> {
        Ok(match self {
            Self::Memory(store) => ReadPin::Memory(store.pin(at)?),
            Self::Runs(store) => ReadPin::Runs(store.pin(at)?),
        })
    }

    pub(crate) async fn events(
        &self,
        keys: &KeyRange,
        revisions: RangeInclusive<Version>,
    ) -> Result<Vec<Event>, Error> {
        match self {
            Self::Memory(store) => Ok(store.events(keys, revisions)?),
            Self::Runs(store) => store.events(&Span::of(keys), revisions).await,
        }
    }
}

impl Snapshot for ReadPin<'_> {
    fn version(&self) -> Version {
        match self {
            Self::Memory(pin) => pin.version(),
            Self::Runs(pin) => pin.version(),
        }
    }

    async fn get(&self, key: &[u8]) -> Result<Option<KeyValue>, Error> {
        match self {
            Self::Memory(pin) => Ok(pin.get(key)),
            Self::Runs(pin) => pin.get(key).await,
        }
    }

    async fn scan(&self, keys: &KeyRange, limit: usize) -> Result<Page, Error> {
        match self {
            Self::Memory(pin) => Ok(pin.scan(keys, limit)),
            Self::Runs(pin) => pin.scan(&Span::of(keys), limit).await,
        }
    }

    async fn count(&self, keys: &KeyRange) -> Result<usize, Error> {
        match self {
            Self::Memory(pin) => Ok(pin.count(keys)),
            Self::Runs(pin) => pin.count(&Span::of(keys)).await,
        }
    }
}

impl ReadPin<'_> {
    /// Visit the visible records in key order using the MVCC export shape.
    pub(crate) async fn visit(
        &self,
        mut visit: impl FnMut(Exported) -> Result<(), ConnectError> + Send,
    ) -> Result<(), ConnectError> {
        if let Self::Memory(pin) = self {
            return pin.export(pin.version()).try_for_each(visit);
        }
        let mut keys = (Bound::Unbounded, Bound::Unbounded);
        loop {
            let page = self.scan(&keys, 128).await.map_err(storage_error)?;
            for KeyValue { key, mod_revision, record } in page.kvs {
                keys.0 = Bound::Excluded(key.clone());
                visit(Exported { key, version: mod_revision, record: Some(record) })?;
            }
            if !page.more {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use basisdb_mvcc::{Events, Op, Txn, Value};
    use basisdb_storage::{Engine, EngineOptions};
    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn run_reads_match_memory_after_flush() -> Result<()> {
        let memory = Arc::new(Store::new());
        let mut engine =
            Engine::open(Arc::new(InMemory::new()), "replica".into(), EngineOptions::default())
                .await?;
        let txn = Txn {
            success: vec![Op::Put { key: b"k".to_vec(), value: Value::Bytes(b"value".to_vec()) }],
            ..Txn::default()
        };
        memory.apply(1, txn.clone(), Events::Skip)?;
        engine.apply(1, txn, Events::Skip).await?;
        engine.flush(1).await?;

        let mem = ReadStore::Memory(memory);
        let runs = ReadStore::Runs(engine.reader().clone());
        let keys = (Bound::Unbounded, Bound::Unbounded);
        let a = mem.pin(1)?;
        let b = runs.pin(1)?;
        assert_eq!(a.get(b"k").await?, b.get(b"k").await?);
        assert_eq!(a.scan(&keys, 1).await?, b.scan(&keys, 1).await?);
        assert_eq!(a.count(&keys).await?, b.count(&keys).await?);
        assert_eq!(mem.events(&keys, 1..=1).await?, runs.events(&keys, 1..=1).await?);
        let (mut mem_export, mut run_export) = (Vec::new(), Vec::new());
        a.visit(|entry| {
            mem_export.push(entry);
            Ok(())
        })
        .await?;
        b.visit(|entry| {
            run_export.push(entry);
            Ok(())
        })
        .await?;
        assert_eq!(mem_export, run_export);
        Ok(())
    }
}
