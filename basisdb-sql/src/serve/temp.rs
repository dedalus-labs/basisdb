//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Each socket owns its temporary namespace. Keeping it in a private store
//! gives disconnect and cancellation the same cleanup semantics as DROP.

use std::ops::ControlFlow;
use std::sync::Arc;

use pgwire::api::ClientInfo;
use sqlparser::ast::{Statement, visit_relations};

use super::ServeError;
use crate::bind::object_name;
use crate::kv::{Kv, Memory, keys};

pub(super) async fn target(
    client: &impl ClientInfo,
    statement: &Statement,
) -> Result<Option<Arc<Memory>>, ServeError> {
    if matches!(statement,Statement::CreateTable(table) if table.temporary) {
        return Ok(Some(client.session_extensions().get_or_insert_with(Memory::new)));
    }
    let Some(db) = client.session_extensions().get::<Memory>() else { return Ok(None) };
    let snapshot = db.snapshot().await?;
    let owns = |name: &sqlparser::ast::ObjectName| -> Result<bool, ServeError> {
        let Ok(name) = object_name(name) else { return Ok(false) };
        // A view over a temporary table belongs to the same socket. Reads
        // and DROP must shadow a permanent relation with the same name.
        Ok(snapshot.get(&keys::descriptor(&name))?.is_some()
            || snapshot.get(&crate::view::key(&name))?.is_some()
            || snapshot.get(&crate::index::metadata_key(&name))?.is_some())
    };
    // sqlparser visits table relations but some DDL targets live outside
    // table factors. They must follow the same lookup as reads.
    let found = match statement {
        Statement::Copy {
            source: sqlparser::ast::CopySource::Table { table_name, .. }, ..
        } => owns(table_name)?,
        Statement::CreateIndex(index) => owns(&index.table_name)?,
        Statement::Drop { names, .. } => {
            names.iter().map(owns).collect::<Result<Vec<_>, _>>()?.into_iter().any(|v| v)
        }
        Statement::Truncate(t) => t
            .table_names
            .iter()
            .map(|v| owns(&v.name))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .any(|v| v),
        _ => match visit_relations(statement, |name| match owns(name) {
            Ok(false) => ControlFlow::Continue(()),
            result => ControlFlow::Break(result),
        }) {
            ControlFlow::Continue(()) => false,
            ControlFlow::Break(result) => result?,
        },
    };
    Ok(found.then_some(db))
}
