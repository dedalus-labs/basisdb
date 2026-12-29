//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Postgres simple and extended queries share one transaction per socket.
//! The text protocol and prepared portals use the same result encoder.

mod copy;
mod diagnostic;
mod extended;
mod settings;
mod temp;
mod transaction;
pub(crate) mod wire;

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use basisdb_columnar::exec::ExecError;
use basisdb_columnar::segment::Segment;
use futures::{Sink, stream};
use pgwire::api::auth::cleartext::CleartextPasswordAuthStartupHandler;
use pgwire::api::auth::{
    AuthSource, DefaultServerParameterProvider, LoginInfo, Password as StoredPassword,
    StartupHandler,
};
use pgwire::api::portal::Format;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{QueryResponse, Response, Tag};
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, NoopHandler, PgWireServerHandlers};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::response::TransactionStatus;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use tokio::net::TcpListener;
use transaction::Transaction;

use crate::Error;
use crate::kv::{Kv, KvError};
use crate::rows::RowError;
use crate::session::{self, Output};
use transaction::Block;

/// The tables a [`Handler`] answers from.
pub trait Catalog: Send + Sync + 'static {
    /// The table names, as of a read that sees every write acknowledged
    /// before the call.
    fn tables(&self) -> impl Future<Output = Result<BTreeSet<String>, CatalogError>> + Send;

    /// Every row of `table`, as segments.
    fn scan(&self, table: &str) -> impl Future<Output = Result<Vec<Segment>, CatalogError>> + Send;
}

/// A catalog that cannot answer.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// The catalog cannot serve a consistent read now, as on a node that is
    /// not the leader. Another node or a later attempt may succeed.
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Internal(String),
}

/// A statement that fails after it lowers.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("cannot execute {0} in a read-only transaction")]
    ReadOnly(&'static str),
    #[error("{0} can only be used in transaction blocks")]
    OutsideTransaction(&'static str),
    #[error("transaction characteristics must be set before any query")]
    TransactionStarted,
    /// The connection requires a rollback after an earlier error.
    #[error("The transaction is aborted. Roll it back before continuing.")]
    Aborted,
    /// A second transaction cannot share this connection.
    #[error("A transaction is already in progress.")]
    Nested,
    #[error(transparent)]
    Sql(#[from] Error),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Execute(#[from] ExecError),
    #[error(transparent)]
    Kv(#[from] KvError),
    #[error(transparent)]
    Rows(#[from] RowError),
    #[error("The executor stopped before it finished: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Encode(#[from] PgWireError),
}

impl ServeError {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Aborted => "25P02",
            Self::Nested | Self::TransactionStarted => "25001",
            Self::OutsideTransaction(_) => "25P01",
            Self::ReadOnly(_) => "25006",
            Self::Sql(e) => e.sqlstate(),
            Self::Catalog(CatalogError::Unavailable(_)) => "57P03",
            Self::Execute(ExecError::TooManyRows { .. }) => "54000",
            Self::Kv(e) => e.sqlstate(),
            Self::Rows(e) => e.sqlstate(),
            Self::Catalog(CatalogError::Internal(_))
            | Self::Execute(_)
            | Self::Join(_)
            | Self::Encode(_) => "XX000",
        }
    }
}

/// Checks the password a client presents at startup.
pub trait Password: Send + Sync + 'static {
    /// Whether `presented` is the password.
    fn verify(&self, presented: &[u8]) -> bool;
}

/// How a connection proves itself before its first query.
#[derive(Clone)]
pub enum Login {
    /// Every connection is trusted.
    Trust,
    /// A cleartext password of any user name, which a refusal answers with
    /// SQLSTATE 28P01.
    Password(Arc<dyn Password>),
}

/// Answers every connection from one database: its document tables and its
/// KV store.
pub struct Handler<D> {
    db: Arc<D>,
    login: Login,
}

impl<D: Catalog + Kv> Handler<D> {
    pub fn new(db: Arc<D>, login: Login) -> Self {
        Self { db, login }
    }
}

fn response(output: Output, format: &Format) -> Result<Response, ServeError> {
    match output {
        Output::Rows { columns, rows } => {
            let fields = Arc::new(wire::fields(&columns, format)?);
            let rows = wire::encode(&fields, &rows)?;
            Ok(Response::Query(QueryResponse::new(fields, stream::iter(rows.into_iter().map(Ok)))))
        }
        Output::Affected { tag, rows } => {
            let rows = usize::try_from(rows).unwrap_or(usize::MAX);
            let tag = match tag {
                // Postgres reports INSERT with the oid of a single row, always 0.
                session::Tag::Insert => Tag::new("INSERT").with_oid(0),
                session::Tag::Update => Tag::new("UPDATE"),
                session::Tag::Delete => Tag::new("DELETE"),
                session::Tag::CreateTable
                | session::Tag::Truncate
                | session::Tag::DropTable
                | session::Tag::CreateView
                | session::Tag::DropView
                | session::Tag::CreateFunction
                | session::Tag::DropFunction
                | session::Tag::AlterTable
                | session::Tag::CreateIndex
                | session::Tag::DropIndex => {
                    return Err(ServeError::Rows(RowError::Unsupported(
                        "a row count for DDL".into(),
                    )));
                }
            };
            Ok(Response::Execution(tag.with_rows(rows)))
        }
        Output::Done { tag } => Ok(Response::Execution(Tag::new(match tag {
            session::Tag::CreateTable => "CREATE TABLE",
            session::Tag::DropTable => "DROP TABLE",
            session::Tag::CreateView => "CREATE VIEW",
            session::Tag::DropView => "DROP VIEW",
            session::Tag::CreateFunction => "CREATE FUNCTION",
            session::Tag::DropFunction => "DROP FUNCTION",
            session::Tag::Truncate => "TRUNCATE TABLE",
            session::Tag::AlterTable => "ALTER TABLE",
            session::Tag::CreateIndex => "CREATE INDEX",
            session::Tag::DropIndex => "DROP INDEX",
            session::Tag::Insert => "INSERT",
            session::Tag::Update => "UPDATE",
            session::Tag::Delete => "DELETE",
        }))),
    }
}

#[async_trait]
impl<D: Catalog + Kv> SimpleQueryHandler for Handler<D> {
    async fn do_query<CI>(&self, client: &mut CI, query: &str) -> PgWireResult<Vec<Response>>
    where
        CI: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        CI::PortalStore: PortalStore,
        CI::Error: Debug,
        PgWireError: From<<CI as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut transaction = take_transaction(client)?;
        let statements =
            match crate::parse::parse_wire(query, !matches!(transaction, Transaction::Idle)) {
                Ok(statements) => statements,
                Err(e) => return Ok(vec![error(&ServeError::Sql(e.into()), query)]),
            };
        if let [statement @ sqlparser::ast::Statement::Copy { .. }] = statements.as_slice() {
            return Ok(vec![copy::begin(&*self.db, client, statement, transaction).await?]);
        }
        let mut responses = Vec::with_capacity(statements.len());
        let multiple = statements.len() > 1;
        for statement in statements {
            if multiple && matches!(transaction, Transaction::Idle) {
                let context = settings::session(client)?;
                let open = transaction.begin(&*self.db, Block::Message);
                if let Err(e) = crate::settings::ACTIVE.scope(context, open).await {
                    responses.push(error(&e, query));
                    return Ok(responses);
                }
            }
            let committing = matches!(statement, sqlparser::ast::Statement::Commit { .. });
            if let Some(reply) =
                settings::apply(client, &statement, &mut transaction, &Format::UnifiedText)?
            {
                responses.push(reply);
                continue;
            }
            let context = settings::active(client, &transaction)?;
            let execute = transaction.run(&*self.db, client, statement, &Format::UnifiedText);
            match crate::settings::ACTIVE.scope(context, execute).await {
                Ok(output) => responses.push(output),
                Err(e) => {
                    // A failed commit ends the transaction. Returning an error
                    // response in a live block would leave pgwire in failed state.
                    if committing && matches!(transaction, Transaction::Idle) {
                        client.set_transaction_status(TransactionStatus::Idle);
                        return Err(PgWireError::UserError(Box::new(diagnostic::info(&e, query))));
                    }
                    responses.push(error(&e, query));
                    return Ok(responses);
                }
            }
        }
        match transaction {
            Transaction::Open { block: Block::Message, .. } => {
                if let Err(e) = transaction.commit(&*self.db, client).await {
                    return Err(PgWireError::UserError(Box::new(diagnostic::info(&e, query))));
                }
            }
            Transaction::Open { block: Block::Explicit, .. } => {
                client.session_extensions().insert(transaction);
            }
            Transaction::Idle | Transaction::Aborted => {}
        }
        Ok(responses)
    }
}

impl<D: Catalog + Kv> PgWireServerHandlers for Handler<D> {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::new(Self { db: Arc::clone(&self.db), login: self.login.clone() })
    }

    fn copy_handler(&self) -> Arc<impl pgwire::api::copy::CopyHandler> {
        Arc::new(Self::new(Arc::clone(&self.db), self.login.clone()))
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::new(Self::new(Arc::clone(&self.db), self.login.clone()))
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::new(match &self.login {
            Login::Trust => Startup::Trust(Arc::clone(&self.db)),
            Login::Password(password) => {
                Startup::Password(Box::new(CleartextPasswordAuthStartupHandler::new(
                    Verifier { db: Arc::clone(&self.db), password: Arc::clone(password) },
                    DefaultServerParameterProvider::default(),
                )))
            }
        })
    }
}

/// The startup flow a [`Login`] selects.
enum Startup<D> {
    Trust(Arc<D>),
    Password(Box<CleartextPasswordAuthStartupHandler<Verifier<D>, DefaultServerParameterProvider>>),
}

/// Refuses a session on a node that can read neither document tables nor row tables, with the
/// error its first query would meet.
async fn admit<D: Catalog + Kv>(db: &D) -> PgWireResult<()> {
    let (Err(_), Err(error)) = tokio::join!(db.tables(), db.snapshot()) else {
        return Ok(());
    };
    // Only a fatal error closes the connection instead of leaving it ready for queries.
    let info = ErrorInfo::new("FATAL".into(), error.sqlstate().into(), error.to_string());
    Err(PgWireError::UserError(Box::new(info)))
}

#[async_trait]
impl<D: Catalog + Kv> StartupHandler for Startup<D> {
    async fn on_startup<CI>(
        &self,
        client: &mut CI,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        CI: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        CI::Error: Debug,
        PgWireError: From<<CI as Sink<PgWireBackendMessage>>::Error>,
    {
        match self {
            Self::Trust(db) => {
                admit(&**db).await?;
                NoopHandler.on_startup(client, message).await
            }
            Self::Password(handler) => handler.on_startup(client, message).await,
        }
    }
}

/// Adapts a [`Password`] to pgwire, whose cleartext flow asks it to verify.
struct Verifier<D> {
    db: Arc<D>,
    password: Arc<dyn Password>,
}

impl<D> Debug for Verifier<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Verifier")
    }
}

#[async_trait]
impl<D: Catalog + Kv> AuthSource for Verifier<D> {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<StoredPassword> {
        // The password is kept only as a digest, so there is none to return.
        Err(PgWireError::InvalidPassword(login.user().unwrap_or_default().to_owned()))
    }

    async fn verify_password(
        &self,
        login: &LoginInfo,
        presented_password: &[u8],
    ) -> PgWireResult<Option<()>> {
        if !self.password.verify(presented_password) {
            return Err(PgWireError::InvalidPassword(login.user().unwrap_or_default().to_owned()));
        }
        // Only a verified client learns which node leads.
        admit(&*self.db).await?;
        Ok(None)
    }
}

/// Answers every connection on `listener` from `db` once it passes `login`,
/// until accepting fails.
pub async fn serve<D: Catalog + Kv>(
    listener: TcpListener,
    db: Arc<D>,
    login: Login,
) -> std::io::Result<()> {
    let handler = Arc::new(Handler::new(db, login));
    loop {
        let (socket, peer) = listener.accept().await?;
        let handler = Arc::clone(&handler);
        tokio::spawn(async move {
            if let Err(error) = pgwire::tokio::process_socket(socket, None, handler).await {
                tracing::warn!(%peer, %error, "SQL connection failed");
            }
        });
    }
}

fn take_transaction(client: &impl ClientInfo) -> PgWireResult<Transaction> {
    // Remove the previous state before any await. On an error or
    // cancellation, dropping the pending query releases the pinned
    // snapshot and the socket cannot recover a partially updated batch.
    Ok(match client.transaction_status() {
        TransactionStatus::Idle => Transaction::Idle,
        TransactionStatus::Error => {
            client.session_extensions().insert(Transaction::Aborted);
            Transaction::Aborted
        }
        TransactionStatus::Transaction => client
            .session_extensions()
            .insert(Transaction::Aborted)
            .and_then(Arc::into_inner)
            .ok_or(PgWireError::NotReadyForQuery)?,
    })
}

fn error(e: &ServeError, query: &str) -> Response {
    Response::Error(Box::new(diagnostic::info(e, query)))
}
