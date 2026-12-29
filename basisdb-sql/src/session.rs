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
use crate::logical::{Command, InsertSource, LExpr, LType, Logical};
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
    CreateView,
    DropView,
    CreateFunction,
    DropFunction,
    Truncate,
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
            && logical
                .table()
                .is_some_and(|t| names.contains(t) && crate::catalog::pg::columns(t).is_none())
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
        && !db.commit(crate::kv::WriteBatch::try_from(txn)?).await?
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
    if let Some(output) = crate::routine::ddl(plan, statement)? {
        return Ok(output);
    }
    if let Some(output) = crate::view::ddl(plan, statement, documents)? {
        return Ok(output);
    }
    if let Some(output) = crate::schema::ddl(plan, statement)? {
        return Ok(output);
    }
    let command = bind_at(statement, plan, documents)?;
    // Rebinding may observe a new table definition. Reject a changed portal
    // contract before allocating identities or committing a RETURNING write.
    if let Some(promised) = bind::parameters::described_columns()
        && *promised != *result_columns(&command, plan)?
    {
        return Err(RowError::Unsupported("a change to a prepared result type".into()).into());
    }
    Ok(match command {
        Command::Explain(logical) => crate::explain::describe(plan, &logical)?,
        Command::Query(logical) => return run_row_query(plan, &logical, planner).await,
        Command::CreateTable { table: desc, unique } => {
            // A new row table must not take a document table's name.
            let documents =
                documents.as_ref().map_err(|e| CatalogError::Unavailable(e.to_string()))?;
            write::create(plan, &desc, documents)?;
            for fields in unique {
                crate::index::declare_unique(plan, &desc, fields)?;
            }
            Output::Done { tag: Tag::CreateTable }
        }
        Command::DropTable { names, if_exists } => {
            for name in names {
                write::drop(plan, &name, if_exists)?;
            }
            Output::Done { tag: Tag::DropTable }
        }
        Command::Insert { table, source, returning, on_conflict } => {
            let desc = plan.require_table(&table)?;
            let mut rows = insert_rows(plan, source, planner)?;
            crate::schema::reserve(db, plan, &desc, &mut rows).await?;
            write::insert(plan, &desc, rows, &returning, on_conflict.as_ref())?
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
pub(crate) fn bind_at(
    statement: &Statement,
    plan: &mut Plan<'_>,
    documents: &Result<BTreeSet<String>, CatalogError>,
) -> Result<Command, ServeError> {
    let routines = crate::routine::load(plan, statement)?;
    let failure: Cell<Option<ServeError>> = Cell::new(None);
    let plan = RefCell::new(plan);
    let schema = |name: &str| {
        let mut plan = plan.borrow_mut();
        match plan.describe(name)? {
            Some(desc) => Ok(Some(TableSchema::Rows(desc))),
            None => match crate::view::lookup(&mut plan, name)? {
                Some(view) => Ok(Some(view)),
                None => crate::catalog::pg::lookup_sequence(&mut plan, name),
            },
        }
    };
    let lookup = |name: &str| match (schema(name), documents) {
        (Ok(Some(desc)), _) => Some(desc),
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
    let command =
        crate::routine::DEFINITIONS.sync_scope(routines, || bind::bind_scoped(statement, &lookup));
    if let Some(e) = failure.take() {
        return Err(e);
    }
    Ok(command.map_err(Error::from)?)
}

/// Describe the bound result without executing the statement.
pub(crate) fn result_columns(
    command: &Command,
    plan: &mut Plan<'_>,
) -> Result<Vec<(String, LType)>, ServeError> {
    Ok(match command {
        Command::Query(logical) => output_columns(logical),
        Command::Explain(_) => crate::explain::columns(),
        Command::Insert { table, returning, .. } if !returning.is_empty() => {
            let desc = plan.require_table(table)?;
            returning
                .iter()
                .map(|&i| {
                    let column = &desc.columns[i];
                    (column.name.clone(), column.ty)
                })
                .collect()
        }
        _ => Vec::new(),
    })
}

fn output_columns(logical: &Logical) -> Vec<(String, LType)> {
    logical.columns().iter().map(|(name, e)| (name.clone(), e.ty())).collect()
}

async fn run_row_query(
    plan: &mut Plan<'_>,
    logical: &Logical,
    planner: &mut Planner,
) -> Result<Output, ServeError> {
    // Wait outside the synchronous row interpreter so cancellation drops
    // the timer and the executor remains available to other connections.
    if let Logical::Project { input, exprs } = logical
        && matches!(**input, Logical::Unit)
        && let [(_, LExpr::Call { function: crate::logical::Function::Sleep, args })] =
            exprs.as_slice()
        && let [delay] = args.as_slice()
    {
        let value = rows::eval(delay, &[])?;
        let result = if value == Value::Null {
            Value::Null
        } else {
            let seconds = rows::arithmetic::float(&value)?;
            let duration = std::time::Duration::try_from_secs_f64(seconds.max(0.0))
                .map_err(|_| RowError::Overflow("sleep duration".into()))?;
            let wake = tokio::time::Instant::now()
                .checked_add(duration)
                .ok_or_else(|| RowError::Overflow("sleep duration".into()))?;
            tokio::time::sleep_until(wake).await;
            Value::Str(String::new())
        };
        return Ok(Output::Rows { columns: output_columns(logical), rows: vec![vec![result]] });
    }
    let rows = query_rows(plan, logical, planner)?;
    Ok(Output::Rows { columns: output_columns(logical), rows })
}

fn query_rows(
    plan: &mut Plan<'_>,
    logical: &Logical,
    planner: &mut Planner,
) -> Result<Vec<Vec<Value>>, RowError> {
    if let Some(path) = crate::index::ordered(plan, logical)? {
        return path.read(plan);
    }
    let mut catalog = crate::catalog::pg::Snapshot::default();
    rows::Execution::new(planner, &mut |table, filter| {
        if crate::catalog::pg::columns(table).is_some() {
            return catalog.scan(plan, table);
        }
        let desc = plan.require_table(table)?;
        Ok(plan.read(&desc, filter)?.into_iter().map(|(_, row)| row).collect())
    })
    .run(logical)
}

/// Finish all reads before staging the first write. Even an insert into its
/// own source table sees each input row once, including earlier batch writes.
fn insert_rows(
    plan: &mut Plan<'_>,
    source: InsertSource,
    planner: &mut Planner,
) -> Result<Vec<Vec<Option<Value>>>, RowError> {
    let evaluate = |exprs: &[Option<LExpr>], row: &[Value]| {
        exprs.iter().map(|e| e.as_ref().map(|e| rows::eval(e, row)).transpose()).collect()
    };
    match source {
        InsertSource::Values(rows) => rows.iter().map(|row| evaluate(row, &[])).collect(),
        InsertSource::Query { input, assignments } => {
            let rows = query_rows(plan, &input, planner)?;
            rows.iter().map(|row| evaluate(&assignments, row)).collect()
        }
    }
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
