//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Runs one statement to its result.
//!
//! A query over an ingested document table runs on the columnar plan. Every
//! other statement reads one snapshot of the KV store: a query runs on the
//! row engine. Explicit transactions stage each write for the eventual commit.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;

use basisdb_columnar::exec::execute as execute_plan;
use basisdb_columnar::plan::Scalar;
use basisdb_mvcc::{OrderedF64, Value};
use sqlparser::ast::Statement;

use crate::catalog::TableSchema;
use crate::kv::{Kv, Snapshot};
use crate::logical::{Command, LType, Logical};
use crate::rows::{self, RowError};
use crate::serve::{Catalog, CatalogError, ServeError};
use crate::write::{self, Batch, Plan};
use crate::{Error, Planner, bind, lower};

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
    /// A schema change to an existing table.
    AlterTable,
    /// A new index published with its entries.
    CreateIndex,
    /// An index removed together with its entries.
    DropIndex,
}

/// Runs `statement`, reading only what it needs. Document tables and row
/// tables may live in different ranges with different leaders, so a node
/// that can read one serves every statement that needs only that one.
///
/// A query first binds against document tables, so a document table shadows
/// a row table of the same name for SELECT while writes still reach the row
/// table. CREATE TABLE refuses a document table's name, but ingest does not
/// yet refuse a row table's name.
pub async fn execute<D: Catalog + Kv>(db: &D, statement: &Statement) -> Result<Output, ServeError> {
    execute_with(db, statement, &mut Planner::default()).await
}

/// Execute a statement with a caller-supplied planning budget. Counters
/// remain available to the caller, including when the operation fails.
pub async fn execute_with<D: Catalog + Kv>(
    db: &D,
    statement: &Statement,
    planner: &mut Planner,
) -> Result<Output, ServeError> {
    execute_in(db, statement, None, planner).await
}

/// Interactive statements share one snapshot and read their own writes.
pub(crate) async fn execute_in<D: Catalog + Kv>(
    db: &D,
    statement: &Statement,
    batch: Option<(&mut Batch, &dyn Snapshot)>,
    planner: &mut Planner,
) -> Result<Output, ServeError> {
    if let Some((batch, snapshot)) = batch {
        let documents = db.tables().await;
        let mut plan = Plan::new(snapshot, batch, true);
        return bind::START
            .scope(plan.timestamp(), run_statement(db, &mut plan, statement, &documents, planner))
            .await;
    }
    let (documents, pin) = tokio::join!(db.tables(), db.snapshot());
    if let Ok(names) = &documents {
        let document = |name: &str| names.contains(name).then_some(TableSchema::Documents);
        if let Ok(Command::Query(logical)) = bind(statement, &document)
            && logical.table().is_some()
        {
            return run_document_query(db, &logical).await;
        }
    }
    let pin = pin?;
    let mut batch = Batch::default();
    let mut plan = Plan::new(pin.as_ref(), &mut batch, false);
    let output = bind::START
        .scope(plan.timestamp(), run_statement(db, &mut plan, statement, &documents, planner))
        .await?;
    commit(db, batch).await?;
    Ok(output)
}

pub(crate) async fn commit(db: &impl Kv, batch: Batch) -> Result<(), ServeError> {
    if let Some(txn) = batch.into_txn()
        && !db.commit(txn).await?
    {
        return Err(RowError::Conflict.into());
    }
    Ok(())
}

async fn run_statement(
    db: &impl Kv,
    plan: &mut Plan<'_>,
    statement: &Statement,
    documents: &Result<BTreeSet<String>, CatalogError>,
    planner: &mut Planner,
) -> Result<Output, ServeError> {
    if let Some(output) = crate::schema::ddl(plan, statement)? {
        return Ok(output);
    }
    let command = bind_at(statement, plan, documents)?;
    Ok(match command {
        Command::Query(logical) => return run_row_query(plan, &logical, planner),
        Command::CreateTable(desc) => {
            // A new row table must not take a document table's name.
            let documents =
                documents.as_ref().map_err(|e| CatalogError::Unavailable(e.to_string()))?;
            write::create(plan, &desc, documents)?;
            Output::Done { tag: Tag::CreateTable }
        }
        Command::DropTable { name } => {
            write::drop(plan, &name)?;
            Output::Done { tag: Tag::DropTable }
        }
        Command::Insert { table, mut rows, returning, on_conflict } => {
            let desc = plan.require_table(&table)?;
            crate::schema::reserve(db, plan, &desc, &mut rows).await?;
            write::insert(plan, &desc, &rows, &returning, on_conflict.as_ref())?
        }
        Command::Update { table, sets, filter } => Output::Affected {
            tag: Tag::Update,
            rows: write::update(plan, &table, &sets, filter.as_ref())?,
        },
        Command::Delete { table, filter } => Output::Affected {
            tag: Tag::Delete,
            rows: write::delete(plan, &table, filter.as_ref())?,
        },
    })
}

/// Binds `statement` against the row tables in the plan, then the document
/// tables. A name that is not a row table needs the document list, so an
/// unreadable list refuses the statement.
fn bind_at(
    statement: &Statement,
    plan: &mut Plan<'_>,
    documents: &Result<BTreeSet<String>, CatalogError>,
) -> Result<Command, ServeError> {
    let failure: Cell<Option<ServeError>> = Cell::new(None);
    let plan = RefCell::new(plan);
    let lookup = |name: &str| match (plan.borrow_mut().describe(name), documents) {
        (Ok(Some(desc)), _) => Some(TableSchema::Rows(desc)),
        (Ok(None), Ok(names)) => names.contains(name).then_some(TableSchema::Documents),
        (Ok(None), Err(e)) => {
            failure.set(Some(CatalogError::Unavailable(e.to_string()).into()));
            None
        }
        (Err(e), _) => {
            failure.set(Some(e.into()));
            None
        }
    };
    let command = bind::bind_scoped(statement, &lookup);
    if let Some(e) = failure.take() {
        return Err(e);
    }
    Ok(command.map_err(Error::from)?)
}

fn output_columns(logical: &Logical) -> Vec<(String, LType)> {
    logical.columns().iter().map(|(name, e)| (name.clone(), e.ty())).collect()
}

fn run_row_query(
    plan: &mut Plan<'_>,
    logical: &Logical,
    planner: &mut Planner,
) -> Result<Output, ServeError> {
    let rows = rows::Execution::new(planner, &mut |table, filter| {
        let desc = plan.require_table(table)?;
        Ok(plan.read(&desc, filter)?.into_iter().map(|(_, row)| row).collect())
    })
    .run(logical)?;
    Ok(Output::Rows { columns: output_columns(logical), rows })
}

async fn run_document_query<D: Catalog>(db: &D, logical: &Logical) -> Result<Output, ServeError> {
    let plan = lower(logical).map_err(Error::from)?;
    let table =
        logical.table().ok_or(Error::Lower(crate::LowerError::Shape("multiple sources")))?;
    let segments = db.scan(table).await?;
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
