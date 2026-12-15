//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Infer PostgreSQL parameters while binding, then substitute typed values
//! at the same binding sites on each execution. The SQL text never changes.

use std::cell::RefCell;
use std::sync::Arc;

use sqlparser::ast::Value;

use crate::error::{SqlError, unsupported};
use crate::logical::{LExpr, LType, Literal};

tokio::task_local! {
    // Scoping these to one statement keeps concurrent connections independent.
    pub(crate) static PARAMETERS: Parameters;
}

pub(crate) enum Parameters {
    /// Declared types are fixed. The first contextual use fills a missing type.
    Describe(RefCell<Vec<Option<LType>>>),
    /// Each bound value retains its wire type even when NULL.
    Bound { values: Vec<(LType, Literal)>, columns: Arc<[(String, LType)]> },
}

/// The columns promised by Describe for the active portal, if any.
pub(crate) fn described_columns() -> Option<Arc<[(String, LType)]>> {
    PARAMETERS
        .try_with(|params| match params {
            Parameters::Describe(_) => None,
            Parameters::Bound { columns, .. } => Some(Arc::clone(columns)),
        })
        .ok()
        .flatten()
}

pub(super) fn resolve(token: &Value, hint: Option<LType>) -> Result<LExpr, SqlError> {
    let Value::Placeholder(name) = token else {
        return Err(unsupported("a non-parameter token in a parameter slot"));
    };
    // PostgreSQL parameter numbers are one-based and the Bind count is u16.
    let slot = name
        .strip_prefix('$')
        .and_then(|s| s.parse::<u16>().ok())
        .and_then(|n| n.checked_sub(1))
        .map(usize::from)
        .ok_or_else(|| SqlError::InvalidParameter(name.clone()))?;
    PARAMETERS
        .try_with(|params| match params {
            Parameters::Describe(types) => {
                let mut types = types.borrow_mut();
                if slot >= types.len() {
                    types.resize(slot + 1, None);
                }
                let ty = *types[slot].get_or_insert_with(|| {
                    hint.filter(|ty| *ty != LType::Unknown).unwrap_or(LType::Text)
                });
                Ok(LExpr::Typed { value: Literal::Null, ty })
            }
            Parameters::Bound { values, .. } => {
                let (ty, value) =
                    values.get(slot).ok_or_else(|| SqlError::InvalidParameter(name.clone()))?;
                Ok(LExpr::Typed { value: value.clone(), ty: *ty })
            }
        })
        .map_err(|_| SqlError::InvalidParameter(name.clone()))?
}
