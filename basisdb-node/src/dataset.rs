//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Authoritative ingested documents and the legacy ingest cutover.

use basisdb_core::catalog::{self, Description, Kind};
use basisdb_core::write::put_row;
use basisdb_mvcc::{Op, Txn, Value};
use basisdb_storage::{Engine, Snapshot};
use connectrpc::ConnectError;
use dedalus_raft::LogIndex;
use sha2::{Digest, Sha256};

use crate::command::{KvApplyResult, KvCommand, KvState, storage_error};
use crate::range::Range;
use crate::service::KvApi;
use crate::session::{MutationRequest, MutationResult};
use crate::tables::lines_sha256;

/// A legacy table name cannot be empty. Keep the activation marker in the
/// backward-readable snapshot metadata alongside the migration queue.
const ACTIVATED: &str = "";

/// The reservation persists with the legacy backlog until its last batch.
#[derive(Clone, Copy)]
struct Publication {
    reserved: Option<i64>,
    publish_name: bool,
}

impl KvApi {
    pub(crate) async fn catalog_range(&self) -> Result<&Range, ConnectError> {
        let span = catalog::tenant_span();
        let range = self.ranges.for_span(&span)?;
        if range.id != self.table_range().id {
            return Err(ConnectError::failed_precondition(
                "tenant 0 catalog and ingest sessions must be in the first range",
            ));
        }
        range.runtime.read_index().await?;
        if range.state.read().await.catalog_ready() {
            return Ok(range);
        }
        let _migration = self
            .catalog_migration
            .acquire()
            .await
            .map_err(|_| ConnectError::unavailable("catalog migration is shutting down"))?;
        if !range.state.read().await.tables.contains_key(ACTIVATED) {
            let legacy = self.ranges.for_key(b"sql/c/").state.read().await.read_store();
            let pin = legacy.pin(legacy.applied()).map_err(storage_error)?;
            if !pin
                .scan(&basisdb_core::keys::prefix(b"sql/c/".to_vec()), 1)
                .await
                .map_err(storage_error)?
                .kvs
                .is_empty()
            {
                return Err(ConnectError::failed_precondition(
                    "export and reload SQL tables stored in the development format",
                ));
            }
        }
        while !range.state.read().await.catalog_ready() {
            match range.runtime.propose(KvCommand::MigrateCatalog).await? {
                KvApplyResult::CatalogMigrated => {}
                _ => return Err(ConnectError::internal("Raft catalog migration command mismatch")),
            }
        }
        Ok(range)
    }
}

impl KvState {
    fn catalog_ready(&self) -> bool {
        self.tables.len() == 1 && self.tables.contains_key(ACTIVATED)
    }

    pub(crate) async fn migrate_catalog(
        &mut self,
        index: LogIndex,
        engine: Option<&mut Engine>,
    ) -> Result<KvApplyResult, ConnectError> {
        if self.catalog_ready() {
            return Ok(KvApplyResult::CatalogMigrated);
        }
        if !self.tables.contains_key(ACTIVATED) {
            let store = self.read_store();
            let pin = store.pin(store.applied()).map_err(storage_error)?;
            if !pin.scan(&catalog::tenant_span(), 1).await.map_err(storage_error)?.kvs.is_empty() {
                return Err(ConnectError::failed_precondition(
                    "existing keys overlap the tenant 0 catalog span",
                ));
            }
            let txn = Txn {
                success: vec![
                    Op::Put { key: catalog::database(), value: catalog::empty_map() },
                    Op::Put { key: catalog::schema(), value: catalog::empty_map() },
                    Op::Put { key: catalog::next(), value: Value::Int(1) },
                ],
                ..Txn::default()
            };
            self.write_documents(index, txn, engine).await?;
            self.tables.insert(ACTIVATED.into(), Vec::new());
            return Ok(KvApplyResult::CatalogMigrated);
        }
        let Some((name, lines)) = self.tables.iter().find(|(name, _)| !name.is_empty()) else {
            return Err(ConnectError::internal("missing catalog migration input"));
        };
        // Bound copies by source bytes as well as row count. A single old
        // request already had a 1 MiB body limit.
        let mut bytes = 0_usize;
        let count = lines
            .iter()
            .rev()
            .take(1024)
            .take_while(|line| {
                bytes = bytes.saturating_add(line.len());
                bytes <= crate::ingest::MAX_INGEST_BYTES
            })
            .count()
            .max(1)
            .min(lines.len());
        let publish_name = count == lines.len();
        let name = name.clone();
        let lines = &lines[lines.len() - count..];
        let reserved = self
            .tables
            .get(ACTIVATED)
            .and_then(|marker| marker.first())
            .map(|id| id.parse().map_err(invalid_catalog))
            .transpose()?;
        let publication = Publication { reserved, publish_name };
        let (id, txn) = self.document_writes(&name, lines, index, [0; 16], publication).await?;
        self.write_documents(index, txn, engine).await?;
        let marker = self
            .tables
            .get_mut(ACTIVATED)
            .ok_or_else(|| ConnectError::internal("missing catalog migration marker"))?;
        marker.clear();
        if !publish_name {
            marker.push(id.to_string());
        }
        if let Some(lines) = self.tables.get_mut(&name) {
            lines.truncate(lines.len() - count);
            if lines.is_empty() {
                self.tables.remove(&name);
            }
        }
        Ok(KvApplyResult::CatalogMigrated)
    }

    pub(crate) async fn apply_catalog_ingest(
        &mut self,
        index: LogIndex,
        ingest: crate::ingest::CatalogIngest,
        engine: Option<&mut Engine>,
    ) -> Result<KvApplyResult, ConnectError> {
        let crate::ingest::CatalogIngest { client_id, sequence, table, lines, seed, limit } =
            ingest;
        let request =
            MutationRequest::Ingest { table: table.clone(), lines_sha256: lines_sha256(&lines) };
        match self.cached(client_id, sequence, &request)? {
            Some(MutationResult::Ingest { index, rows }) => {
                return Ok(KvApplyResult::Ingest { index, rows });
            }
            Some(_) => return Err(ConnectError::internal("session result mismatch")),
            None => {}
        }
        if !self.catalog_ready() {
            return Err(ConnectError::unavailable("the catalog migration is pending"));
        }
        let publication = Publication { reserved: None, publish_name: true };
        let (_, txn) = self.document_writes(&table, &lines, index, seed, publication).await?;
        let mut bytes = self.read_store().bytes();
        for op in &txn.success {
            if let Op::Put { key, value } = op {
                bytes = bytes.saturating_add((key.len() + value.payload_bytes()) as u64);
            }
        }
        if bytes > limit {
            return Err(ConnectError::resource_exhausted("database is full"));
        }
        self.write_documents(index, txn, engine).await?;
        let rows = lines.len();
        self.record_result(client_id, sequence, request, MutationResult::Ingest { index, rows })?;
        Ok(KvApplyResult::Ingest { index, rows })
    }

    async fn document_writes(
        &self,
        table: &str,
        lines: &[String],
        index: LogIndex,
        seed: [u8; 16],
        publication: Publication,
    ) -> Result<(i64, Txn), ConnectError> {
        let store = self.read_store();
        let pin = store.pin(store.applied()).map_err(storage_error)?;
        let mut txn = Txn::default();
        let name = catalog::name(table);
        let binding = pin.get(&name).await.map_err(storage_error)?;
        compare(&mut txn, name.clone(), binding.as_ref());
        let bound_id = binding
            .as_ref()
            .map(|entry| catalog::dataset_id(&entry.record.value))
            .transpose()
            .map_err(invalid_catalog)?;
        let (id, description) = if let Some(id) = bound_id.or(publication.reserved) {
            let key = catalog::description(id);
            let entry = pin
                .get(&key)
                .await
                .map_err(storage_error)?
                .ok_or_else(|| invalid_catalog("dataset has no description"))?;
            compare(&mut txn, key, Some(&entry));
            let description = Description::decode(&entry.record.value).map_err(invalid_catalog)?;
            if description.kind != Kind::Documents {
                return Err(ConnectError::already_exists(format!("Table {table} is a SQL table.")));
            }
            (id, description)
        } else {
            for key in [catalog::database(), catalog::schema()] {
                let entry = pin.get(&key).await.map_err(storage_error)?;
                compare(&mut txn, key.clone(), entry.as_ref());
                if entry.is_none() {
                    txn.success.push(Op::Put { key, value: catalog::empty_map() });
                }
            }
            let counter = catalog::next();
            let entry = pin.get(&counter).await.map_err(storage_error)?;
            compare(&mut txn, counter.clone(), entry.as_ref());
            let id = match entry.as_ref().map(|entry| &entry.record.value) {
                None => 1,
                Some(Value::Int(id)) if *id > 0 => *id,
                _ => return Err(invalid_catalog("dataset counter")),
            };
            let next = id
                .checked_add(1)
                .ok_or_else(|| ConnectError::resource_exhausted("dataset id exhausted"))?;
            let description = Description::documents();
            let key = catalog::description(id);
            compare(&mut txn, key.clone(), None);
            txn.success.extend([
                Op::Put { key: counter, value: Value::Int(next) },
                Op::Put { key, value: description.encode() },
            ]);
            (id, description)
        };
        if bound_id.is_none() && publication.publish_name {
            txn.success.push(Op::Put { key: name, value: catalog::name_value(id) });
        }
        for (offset, line) in lines.iter().enumerate() {
            let mut hash = Sha256::new();
            hash.update(seed);
            hash.update(index.to_be_bytes());
            hash.update((offset as u64).to_be_bytes());
            let key = Value::Bytes(hash.finalize()[..16].to_vec());
            let json = serde_json::from_str(line)
                .map_err(|error| ConnectError::invalid_argument(error.to_string()))?;
            let value = Value::from_json(json)
                .map_err(|error| ConnectError::invalid_argument(error.to_string()))?;
            let op = put_row(id, &description, value, Some(&key))
                .map_err(|error| ConnectError::invalid_argument(error.to_string()))?;
            if let Op::Put { key, .. } = &op {
                compare(&mut txn, key.clone(), None);
            }
            txn.success.push(op);
        }
        Ok((id, txn))
    }

    async fn write_documents(
        &self,
        index: LogIndex,
        txn: Txn,
        engine: Option<&mut Engine>,
    ) -> Result<(), ConnectError> {
        let outcome = self.apply_operations(index, txn, engine).await?;
        if !outcome.succeeded {
            return Err(ConnectError::aborted("the dataset changed during ingest"));
        }
        self.changes.publish(outcome.events);
        Ok(())
    }
}

fn compare(txn: &mut Txn, key: Vec<u8>, entry: Option<&basisdb_mvcc::KeyValue>) {
    use basisdb_mvcc::{Compare, CompareResult, Target};
    txn.compares.push(Compare {
        keys: basisdb_core::keys::single(key),
        target: Target::Mod(entry.map_or(0, |entry| entry.mod_revision)),
        result: CompareResult::Equal,
    });
}

fn invalid_catalog(error: impl std::fmt::Display) -> ConnectError {
    ConnectError::internal(format!("invalid catalog: {error}"))
}
