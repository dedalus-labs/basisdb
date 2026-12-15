//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Prepared statements hold syntax and a description, never data or a
//! snapshot. Execution reuses the socket's normal transaction machinery.

mod describe;
mod params;

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use futures::{Sink, SinkExt};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::ExtendedQueryHandler;
use pgwire::api::results::{FieldInfo, Response};
use pgwire::api::stmt::QueryParser;
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{ClientInfo, ClientPortalStore, DEFAULT_NAME, Type};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::extendedquery::{Bind, BindComplete};
use pgwire::messages::response::TransactionStatus;
use sqlparser::ast::Statement;

use super::settings;
use super::wire::{self, invalid};
use super::{Catalog, Handler, Kv, ServeError, Transaction, diagnostic, take_transaction};
use crate::bind::parameters::{PARAMETERS, Parameters};
use crate::logical::LType;
use crate::settings::ACTIVE;

/// The description Parse established for this statement on this connection.
#[derive(Clone, Debug)]
pub struct Prepared {
    sql: String,
    statement: Statement,
    parameters: Vec<LType>,
    columns: Arc<[(String, LType)]>,
}

fn report(error: &ServeError, query: &str) -> PgWireError {
    PgWireError::UserError(Box::new(diagnostic::info(error, query)))
}

#[async_trait]
impl<D: Catalog + Kv> QueryParser for Handler<D> {
    type Statement = Prepared;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Option<Prepared>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let in_txn = client.transaction_status() != TransactionStatus::Idle;
        let mut statements = crate::parse::parse_wire(sql, in_txn)
            .map_err(|e| report(&ServeError::Sql(e.into()), sql))?;
        let Some(statement) = statements.pop() else { return Ok(None) };
        if !statements.is_empty() {
            return Err(invalid(
                "42601",
                "cannot insert multiple commands into a prepared statement",
            ));
        }
        let mut prepared = Prepared {
            sql: sql.to_owned(),
            statement,
            parameters: vec![],
            columns: Arc::default(),
        };
        let context = settings::session(client)?;
        ACTIVE.scope(context, prepared.describe(client, &*self.db, types)).await?;
        Ok(Some(prepared))
    }

    fn get_parameter_types(&self, stmt: &Prepared) -> PgWireResult<Vec<Type>> {
        Ok(stmt.parameters.iter().copied().map(wire::datatype).collect())
    }

    fn get_result_schema(
        &self,
        stmt: &Prepared,
        format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        wire::fields(&stmt.columns, format.unwrap_or(&Format::UnifiedText))
    }
}

#[async_trait]
impl<D: Catalog + Kv> ExtendedQueryHandler for Handler<D> {
    type Statement = Prepared;
    type QueryParser = Self;

    fn query_parser(&self) -> Arc<Self> {
        Arc::new(Self::new(Arc::clone(&self.db), self.login.clone()))
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        let store = client.portal_store();
        let entry =
            store.get_statement(name).ok_or_else(|| PgWireError::StatementNotFound(name.into()))?;
        let prepared = entry.value().map(|s| &s.statement);
        params::validate(&message, prepared)?;
        match entry {
            Entry::Value(statement) => {
                let portal = Portal::try_new(&message, statement)?;
                wire::fields(&portal.statement.statement.columns, &portal.result_column_format)?;
                store.put_portal(Arc::new(portal));
            }
            Entry::Empty => {
                store.put_empty_portal(message.portal_name.as_deref().unwrap_or(DEFAULT_NAME));
            }
        }
        client.send(PgWireBackendMessage::BindComplete(BindComplete::new())).await?;
        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Prepared>,
        _: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let prepared = &portal.statement.statement;
        let mut transaction = take_transaction(client)?;
        if matches!(prepared.statement, Statement::Copy { .. }) {
            return super::copy::begin(&*self.db, client, &prepared.statement, transaction).await;
        }
        if let Some(reply) = settings::apply(
            client,
            &prepared.statement,
            &mut transaction,
            &portal.result_column_format,
        )? {
            if matches!(transaction, Transaction::Open { .. }) {
                client.session_extensions().insert(transaction);
            }
            return Ok(reply);
        }
        let context = settings::active(client, &transaction)?;
        let format = &portal.result_column_format;
        let bindings = Parameters::Bound {
            values: ACTIVE.sync_scope(context.clone(), || params::decode(portal))?,
            columns: Arc::clone(&prepared.columns),
        };
        let execute = transaction.run(&*self.db, client, prepared.statement.clone(), format);
        let response =
            ACTIVE.scope(context, PARAMETERS.scope(bindings, execute)).await.map_err(|e| {
                if matches!(prepared.statement, Statement::Commit { .. })
                    && matches!(transaction, Transaction::Idle)
                {
                    client.set_transaction_status(TransactionStatus::Idle);
                }
                report(&e, &prepared.sql)
            })?;
        if let Response::Query(output) = &response
            && *output.row_schema() != wire::fields(&prepared.columns, format)?
        {
            return Err(invalid("0A000", "cached plan must not change result type"));
        }
        if matches!(transaction, Transaction::Open { .. }) {
            client.session_extensions().insert(transaction);
        }
        Ok(response)
    }
}
