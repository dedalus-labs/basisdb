//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! PostgreSQL COPY owns one per-connection statement. No data reaches the
//! transaction until `CopyDone`, so a cancelled or disconnected load is inert.

mod text;

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use basisdb_mvcc::Value;
use futures::{Sink, SinkExt, stream};
use pgwire::api::ClientInfo;
use pgwire::api::copy::CopyHandler;
use pgwire::api::results::{CopyResponse, Response, Tag};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::copy::{CopyData, CopyDone, CopyFail};
use sqlparser::ast::{CopySource, CopyTarget, Statement};

use super::wire::{self, invalid};
use super::{Catalog, Handler, Kv, ServeError, Transaction, settings};
use crate::bind;
use crate::catalog::TableDesc;
use crate::kv::Pinned;
use crate::logical::{LExpr, Literal};
use crate::write::{Batch, Plan};
use crate::{Planner, SqlError, rows, schema, session, write};

/// Message boundaries can split UTF-8, escapes or rows. Bound all messages
/// of one load together before decoding the complete statement.
const MAX_INPUT: usize = 1 << 20;
/// Bound the expansion of a tab-heavy input into nullable values.
const MAX_SLOTS: usize = 65_536;

struct Load {
    // Resolve the destination once, before accepting any bytes. The same
    // store owns the pinned snapshot, identity reservations and commit.
    temp: Option<Arc<crate::kv::Memory>>,
    snapshot: Pinned,
    batch: Batch,
    scope: Option<Box<settings::Scope>>,
    table: TableDesc,
    targets: Vec<usize>,
    data: Vec<u8>,
}

enum State {
    Empty,
    Receiving(Box<Load>),
    TooLarge,
}

impl State {
    /// A cancelled operation must not leave a partial statement accessible.
    fn take(client: &impl ClientInfo) -> PgWireResult<Self> {
        client
            .session_extensions()
            .insert(Self::Empty)
            .and_then(Arc::into_inner)
            .ok_or(PgWireError::NotReadyForQuery)
    }
}

fn sql_error(error: SqlError) -> PgWireError {
    failure(crate::Error::from(error))
}

fn failure(error: impl Into<ServeError>) -> PgWireError {
    PgWireError::UserError(Box::new(super::diagnostic::info(&error.into(), "")))
}

pub(super) async fn begin(
    db: &(impl Catalog + Kv),
    client: &impl ClientInfo,
    statement: &Statement,
    mut transaction: Transaction,
) -> PgWireResult<Response> {
    let Statement::Copy { source, target, to, options, legacy_options, payload: None } = statement
    else {
        return Err(invalid("0A000", "COPY requires the streaming protocol"));
    };
    transaction.authorize(statement).map_err(failure)?;
    let temp = super::temp::target(client, statement).await.map_err(failure)?;
    if temp.is_some() && !matches!(transaction, Transaction::Idle) {
        return Err(invalid("0A000", "temporary tables inside a transaction block"));
    }
    if !options.is_empty() || !legacy_options.is_empty() {
        return Err(invalid("0A000", "COPY supports the default text format"));
    }
    match (source, to, target) {
        (CopySource::Table { table_name, columns }, false, CopyTarget::Stdin) => {
            let context = settings::active(client, &transaction)?;
            let table = crate::settings::ACTIVE
                .sync_scope(context, || bind::relation_name(table_name))
                .map_err(sql_error)?;
            let columns = columns.iter().cloned().map(Into::into).collect::<Vec<_>>();
            load(db, client, &table, &columns, transaction, temp).await
        }
        (_, true, CopyTarget::Stdout) => {
            let context = settings::active(client, &transaction)?;
            match temp {
                Some(store) => {
                    crate::settings::ACTIVE
                        .scope(context, export(&*store, client, source, transaction))
                        .await
                }
                None => {
                    crate::settings::ACTIVE
                        .scope(context, export(db, client, source, transaction))
                        .await
                }
            }
        }
        _ => Err(invalid("0A000", "expected COPY FROM STDIN or COPY TO STDOUT")),
    }
}

async fn load(
    db: &impl Kv,
    client: &impl ClientInfo,
    name: &str,
    columns: &[sqlparser::ast::ObjectName],
    transaction: Transaction,
    temp: Option<Arc<crate::kv::Memory>>,
) -> PgWireResult<Response> {
    let (snapshot, mut batch, scope) = match transaction {
        Transaction::Open { snapshot, batch, scope, .. } => (snapshot, batch, Some(scope)),
        Transaction::Idle => {
            let pin = match &temp {
                Some(store) => store.snapshot().await,
                None => db.snapshot().await,
            };
            (pin.map_err(failure)?, Batch::default(), None)
        }
        Transaction::Aborted => return Err(failure(ServeError::Aborted)),
    };
    let table =
        Plan::new(&*snapshot, &mut batch, scope.is_some()).require_table(name).map_err(failure)?;
    let targets = bind::bind_targets(&table, columns).map_err(sql_error)?;
    let count = targets.len();
    if count > i16::MAX as usize {
        return Err(invalid("54000", "too many COPY columns"));
    }
    let load = Load { temp, snapshot, batch, scope, table, targets, data: Vec::new() };
    client.session_extensions().insert(State::Receiving(Box::new(load)));
    Ok(Response::CopyIn(CopyResponse::new(0, count, stream::empty())))
}

/// The table form and a COPY query both read the caller's snapshot.
async fn export(
    db: &(impl Catalog + Kv),
    client: &impl ClientInfo,
    source: &CopySource,
    mut transaction: Transaction,
) -> PgWireResult<Response> {
    let (batch, snapshot) = match &mut transaction {
        Transaction::Open { batch, snapshot, .. } => (batch, snapshot),
        Transaction::Idle => (&mut Batch::default(), &mut db.snapshot().await.map_err(failure)?),
        Transaction::Aborted => return Err(failure(ServeError::Aborted)),
    };
    let (columns, rows) = match source {
        CopySource::Query(query) => {
            let output = session::execute_in(
                db,
                &Statement::Query(query.clone()),
                Some((batch, &**snapshot)),
                &mut Planner::default(),
            )
            .await
            .map_err(failure)?;
            let session::Output::Rows { columns, rows } = output else {
                return Err(invalid("0A000", "COPY query must return rows"));
            };
            (columns, rows)
        }
        CopySource::Table { table_name, columns } => {
            let mut plan = Plan::new(&**snapshot, batch, true);
            let name = bind::relation_name(table_name).map_err(sql_error)?;
            let table = plan.require_table(&name).map_err(failure)?;
            let names = columns.iter().cloned().map(Into::into).collect::<Vec<_>>();
            let targets = bind::bind_targets(&table, &names).map_err(sql_error)?;
            let fields = targets
                .iter()
                .map(|&i| {
                    let column = &table.columns[i];
                    (column.name.clone(), column.ty)
                })
                .collect::<Vec<_>>();
            let rows = plan
                .read(&table, None)
                .map_err(failure)?
                .into_iter()
                .map(|(_, mut row)| {
                    targets.iter().map(|&i| std::mem::replace(&mut row[i], Value::Null)).collect()
                })
                .collect();
            (fields, rows)
        }
    };
    if columns.len() > i16::MAX as usize {
        return Err(invalid("54000", "too many COPY columns"));
    }
    let output = wire::copy(&columns, rows).map_err(failure)?;
    if matches!(transaction, Transaction::Open { .. }) {
        client.session_extensions().insert(transaction);
    }
    Ok(Response::CopyOut(output))
}

impl Load {
    fn rows(&self) -> PgWireResult<Vec<Vec<Option<Value>>>> {
        let mut rows = Vec::new();
        for record in text::records(&self.data) {
            if rows.len() == crate::MAX_STATEMENT_ROWS
                || self.table.columns.len() > MAX_SLOTS / (rows.len() + 1)
            {
                return Err(invalid("54000", "COPY exceeds the statement limit"));
            }
            let mut fields = text::fields(record);
            let mut row = vec![None; self.table.columns.len()];
            for &index in &self.targets {
                let raw = fields.next().ok_or_else(|| invalid("22P04", "missing COPY field"))?;
                let value = match text::decode(raw)? {
                    Some(value) => Literal::Text(value),
                    None => Literal::Null,
                };
                let expr =
                    bind::assignment(&self.table, index, LExpr::Lit(value)).map_err(sql_error)?;
                row[index] = Some(rows::eval(&expr, &[]).map_err(failure)?);
            }
            if fields.next().is_some() {
                return Err(invalid("22P04", "extra data after last expected column"));
            }
            rows.push(row);
        }
        Ok(rows)
    }

    async fn finish(mut self, db: &impl Kv, client: &impl ClientInfo) -> PgWireResult<usize> {
        let mut rows = self.rows()?;
        let count = rows.len();
        let mut plan = Plan::new(&*self.snapshot, &mut self.batch, self.scope.is_some());
        schema::reserve(db, &mut plan, &self.table, &mut rows).await.map_err(failure)?;
        write::insert(&mut plan, &self.table, rows, &[], None).map_err(failure)?;
        if let Some(scope) = self.scope {
            let transaction = Transaction::Open {
                block: super::transaction::Block::Explicit,
                batch: self.batch,
                snapshot: self.snapshot,
                scope,
            };
            client.session_extensions().insert(transaction);
        } else {
            session::commit(db, self.batch).await.map_err(failure)?;
        }
        Ok(count)
    }
}

#[async_trait]
impl<D: Catalog + Kv> CopyHandler for Handler<D> {
    async fn on_copy_data<C>(&self, client: &mut C, chunk: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // Drain an oversized request through its terminal message to keep
        // the next query synchronized with the socket's protocol state.
        let mut state = State::take(client)?;
        match &mut state {
            State::Receiving(load) if chunk.data.len() <= MAX_INPUT - load.data.len() => {
                load.data.extend_from_slice(&chunk.data);
            }
            State::Receiving(_) | State::TooLarge => state = State::TooLarge,
            State::Empty => return Err(PgWireError::NotReadyForQuery),
        }
        client.session_extensions().insert(state);
        Ok(())
    }

    async fn on_copy_done<C>(&self, client: &mut C, _: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let load = match State::take(client)? {
            State::Receiving(load) => load,
            State::TooLarge => return Err(invalid("54000", "COPY input exceeds one MiB")),
            State::Empty => return Err(PgWireError::NotReadyForQuery),
        };
        let context = match &load.scope {
            Some(scope) => scope.current.clone(),
            None => settings::session(client)?,
        };
        let count = match load.temp.clone() {
            Some(store) => {
                crate::settings::ACTIVE.scope(context, load.finish(&*store, client)).await?
            }
            None => crate::settings::ACTIVE.scope(context, load.finish(&*self.db, client)).await?,
        };
        let tag = Tag::new("COPY").with_rows(count);
        client
            .send(PgWireBackendMessage::CommandComplete(tag.into()))
            .await
            .map_err(PgWireError::from)
    }

    async fn on_copy_fail<C>(&self, client: &mut C, _: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        client.session_extensions().insert(State::Empty);
        invalid("57014", "COPY from stdin failed")
    }
}
