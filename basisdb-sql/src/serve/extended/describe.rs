//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Resolve parameter and result types against the current catalog without
//! executing writes or allocating identity values.

use std::cell::RefCell;
use std::collections::BTreeSet;

use pgwire::api::{ClientInfo, Type};
use pgwire::error::PgWireResult;
use sqlparser::ast::Statement;

use super::{
    Catalog, Kv, PARAMETERS, Parameters, Prepared, ServeError, Transaction, params, report,
    take_transaction,
};
use crate::SqlError;
use crate::logical::LType;
use crate::serve::CatalogError;
use crate::session;
use crate::write::{Batch, Plan};

impl Prepared {
    pub(super) async fn describe(
        &mut self,
        client: &impl ClientInfo,
        db: &(impl Catalog + Kv),
        types: &[Option<Type>],
    ) -> PgWireResult<()> {
        let types = types
            .iter()
            .map(|ty| params::logical(ty.as_ref()))
            .collect::<PgWireResult<Vec<_>>>()?;
        let result = match &self.statement {
            Statement::Query(_)
            | Statement::Explain { .. }
            | Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_) => {
                let documents = db.tables().await;
                let mut transaction = take_transaction(client)?;
                match &mut transaction {
                    Transaction::Open { batch, snapshot, .. } => {
                        let mut plan = Plan::new(&**snapshot, batch, true);
                        let result = self.bind(&mut plan, &documents, types);
                        client.session_extensions().insert(transaction);
                        result
                    }
                    Transaction::Idle => {
                        let pin = db
                            .snapshot()
                            .await
                            .map_err(|e| report(&ServeError::Kv(e), &self.sql))?;
                        let mut batch = Batch::default();
                        let mut plan = Plan::new(&*pin, &mut batch, false);
                        self.bind(&mut plan, &documents, types)
                    }
                    Transaction::Aborted => Err(ServeError::Aborted),
                }
            }
            // COPY IN switches the frontend to a streaming protocol.
            // Reject a forbidden transfer before it opens an input stream.
            // Execution also checks portals prepared in a different block.
            Statement::Copy { .. } if types.is_empty() => {
                Transaction::check_access(&self.statement, crate::settings::current().read_only)
            }
            Statement::ShowVariable { variable } if types.is_empty() && variable.len() == 1 => {
                let key = &variable[0].value;
                let (name, _) = crate::settings::display(&crate::settings::current(), key)
                    .ok_or_else(|| {
                        super::invalid(
                            "42704",
                            &format!("unrecognized configuration parameter \"{key}\""),
                        )
                    })?;
                self.columns = vec![(name.into(), LType::Text)].into();
                Ok(())
            }
            _ if types.is_empty() => Ok(()),
            _ => {
                return Err(super::invalid(
                    "0A000",
                    "parameters require a query or data modification",
                ));
            }
        };
        result.map_err(|e| report(&e, &self.sql))
    }

    fn bind(
        &mut self,
        plan: &mut Plan<'_>,
        documents: &Result<BTreeSet<String>, CatalogError>,
        types: Vec<Option<LType>>,
    ) -> Result<(), ServeError> {
        let params = Parameters::Describe(RefCell::new(types));
        PARAMETERS.sync_scope(params, || {
            let command = crate::bind::START.sync_scope(plan.timestamp(), || {
                session::bind_at(&self.statement, plan, documents)
            })?;
            self.columns = session::result_columns(&command, plan)?.into();
            PARAMETERS.with(|params| {
                let Parameters::Describe(types) = params else {
                    unreachable!("the enclosing scope owns the description")
                };
                for (i, ty) in types.take().into_iter().enumerate() {
                    let ty = ty.ok_or_else(|| {
                        crate::Error::Sql(SqlError::IndeterminateParameter(i + 1))
                    })?;
                    self.parameters.push(ty);
                }
                Ok(())
            })
        })
    }
}
