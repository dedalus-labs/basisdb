//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Runs one statement to its result.
//!
//! A query over an ingested document table runs on the columnar plan. Every
//! other statement reads one snapshot of the KV store: a query runs on the
//! row engine, and a write commits one transaction.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::Bound;

use basisdb_columnar::exec::execute as execute_plan;
use basisdb_columnar::plan::Scalar;
use basisdb_columnar::segment::{InvalidLines, Segment};
use basisdb_core::catalog;
use basisdb_core::{OrderedF64, Value};
use basisdb_storage::Snapshot;
use sqlparser::ast::Statement;

use crate::catalog::TableSchema;
use crate::kv::Kv;
use crate::logical::{Command, LType, Logical};
use crate::rows::{self, RowError};
use crate::serve::{Catalog, CatalogError, ServeError};
use crate::write::{self, Plan};
use crate::{Error, bind, lower};

/// What a statement returns.
#[derive(Debug, Clone, PartialEq)]
pub enum Output {
    Rows { columns: Vec<(String, LType)>, rows: Vec<Vec<Value>> },
    Affected { tag: Tag, rows: u64 },
    Done { tag: Tag },
}

/// The command a write completes, as Postgres names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tag {
    Insert,
    Update,
    Delete,
    CreateTable,
    DropTable,
    AlterTable,
}

/// Run a statement using one authoritative catalog and data snapshot.
pub async fn execute<D: Catalog + Kv>(db: &D, statement: &Statement) -> Result<Output, ServeError> {
    let pin = db.snapshot().await?;
    let mut plan = Plan::new(&pin);
    let mut resolved = BTreeMap::new();
    let command = loop {
        let (result, missing) = {
            let missing = RefCell::new(None);
            let result = bind(statement, &|name: &str| {
                if let Some(schema) = resolved.get(name) {
                    return Option::<TableSchema>::clone(schema);
                }
                missing.replace(Some(name.to_owned()));
                None
            });
            (result, missing.into_inner())
        };
        if let Some(name) = missing {
            let schema = match plan.describe(&name).await? {
                Some(schema) => Some(schema),
                None if db.tables().await?.contains(&name) => Some(TableSchema::Documents(0)),
                None => None,
            };
            resolved.insert(name, schema);
        } else {
            break result.map_err(Error::from)?;
        }
    };

    let mut creating = None;
    let output = match command {
        Command::Query(logical) => {
            return match resolved.get(logical.table()).and_then(Option::as_ref) {
                Some(TableSchema::Documents(id)) => {
                    let lowered = lower(&logical).map_err(Error::from)?;
                    let segments = if *id == 0 {
                        db.scan(logical.table()).await?
                    } else {
                        document_segments(&pin, *id).await?
                    };
                    run_document_query(&logical, lowered, segments).await
                }
                _ => run_row_query(&mut plan, &logical).await,
            };
        }
        Command::CreateTable(desc) => {
            if db.tables().await?.contains(&desc.name) {
                return Err(RowError::DuplicateTable(desc.name).into());
            }
            write::create(&mut plan, &desc).await?;
            creating = Some(desc.name);
            Output::Done { tag: Tag::CreateTable }
        }
        Command::DropTable { name } => {
            write::drop(&mut plan, &name).await?;
            Output::Done { tag: Tag::DropTable }
        }
        Command::RenameTable { name, new } => {
            if db.tables().await?.contains(&new) {
                return Err(RowError::DuplicateTable(new).into());
            }
            write::rename_table(&mut plan, &name, &new).await?;
            Output::Done { tag: Tag::AlterTable }
        }
        Command::RenameColumn { name, old, new } => {
            write::rename_column(&mut plan, &name, &old, &new).await?;
            Output::Done { tag: Tag::AlterTable }
        }
        Command::Insert { table, rows } => Output::Affected {
            tag: Tag::Insert,
            rows: write::insert(&mut plan, &table, &rows).await?,
        },
        Command::Update { table, sets, filter } => Output::Affected {
            tag: Tag::Update,
            rows: write::update(&mut plan, &table, &sets, filter.as_ref()).await?,
        },
        Command::Delete { table, filter } => Output::Affected {
            tag: Tag::Delete,
            rows: write::delete(&mut plan, &table, filter.as_ref()).await?,
        },
    };
    if let Some(txn) = plan.into_txn()
        && !db.commit(txn).await?
    {
        if let Some(name) = creating {
            let retry = db.snapshot().await?;
            if Plan::new(&retry).describe(&name).await?.is_some() {
                return Err(RowError::DuplicateTable(name).into());
            }
        }
        return Err(RowError::Conflict.into());
    }
    Ok(output)
}

async fn document_segments(pin: &impl Snapshot, id: i64) -> Result<Vec<Segment>, ServeError> {
    const PAGE_ROWS: usize = 4096;
    let mut span = catalog::rows(id);
    let mut segments = Vec::new();
    loop {
        let page = pin
            .scan(&span, PAGE_ROWS)
            .await
            .map_err(|error| CatalogError::Unavailable(error.to_string()))?;
        if page.kvs.is_empty() {
            return Ok(segments);
        }
        if let Some(last) = page.kvs.last() {
            span.0 = Bound::Excluded(last.key.clone());
        }
        let more = page.more;
        let segment = tokio::task::spawn_blocking(move || {
            let lines = page
                .kvs
                .iter()
                .map(|row| {
                    let json = row
                        .record
                        .value
                        .to_json()
                        .map_err(|error| CatalogError::Internal(error.to_string()))?;
                    serde_json::to_vec(&json)
                        .map_err(|error| CatalogError::Internal(error.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Segment::build(&lines, 1, InvalidLines::Reject)
                .map(|built| built.segment)
                .map_err(|error| CatalogError::Internal(error.to_string()))
        })
        .await??;
        segments.push(segment);
        if !more {
            return Ok(segments);
        }
    }
}

fn output_columns(logical: &Logical) -> Vec<(String, LType)> {
    logical.columns().iter().map(|(name, e)| (name.clone(), e.ty())).collect()
}

async fn run_row_query(
    plan: &mut Plan<'_, impl Snapshot>,
    logical: &Logical,
) -> Result<Output, ServeError> {
    let desc = plan.require_table(logical.table()).await?;
    let rows =
        plan.read(&desc, logical.scan_filter()).await?.into_iter().map(|(_, row)| row).collect();
    Ok(Output::Rows { columns: output_columns(logical), rows: rows::run(logical, rows)? })
}

async fn run_document_query(
    logical: &Logical,
    plan: basisdb_columnar::plan::Plan,
    segments: Vec<Segment>,
) -> Result<Output, ServeError> {
    let table = tokio::task::spawn_blocking(move || execute_plan(&plan, &segments)).await??;
    let rows =
        table.rows.into_iter().map(|row| row.into_iter().map(scalar_to_value).collect()).collect();
    Ok(Output::Rows { columns: output_columns(logical), rows })
}

fn scalar_to_value(scalar: Scalar) -> Value {
    match scalar {
        Scalar::Null => Value::Null,
        Scalar::Bool(b) => Value::Bool(b),
        Scalar::Int(n) => Value::Int(n),
        Scalar::Float(x) => Value::Float(OrderedF64::new(x)),
        Scalar::Str(s) => Value::Str(s),
    }
}
