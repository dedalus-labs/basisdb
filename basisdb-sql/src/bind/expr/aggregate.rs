//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Records aggregate ownership before nested queries simplify their expressions.

use std::cell::RefCell;

use super::Exprs;
use crate::error::{SqlError, unsupported};
use crate::logical::{LAgg, LExpr};

#[derive(Default)]
struct Input {
    local: bool,
    outer: bool,
}

#[derive(Default)]
pub(in crate::bind) struct References {
    inputs: RefCell<Vec<Input>>,
}

pub(in crate::bind) struct Inputs<'a>(&'a References);

impl References {
    pub(in crate::bind) fn enter(&self) -> Inputs<'_> {
        self.inputs.borrow_mut().push(Input::default());
        Inputs(self)
    }

    pub(in crate::bind) fn record(&self, local: bool) {
        for input in self.inputs.borrow_mut().iter_mut() {
            input.local |= local;
            input.outer |= !local;
        }
    }

    fn outer_only(&self) -> bool {
        self.inputs.borrow().last().is_some_and(|input| input.outer && !input.local)
    }
}

impl Drop for Inputs<'_> {
    fn drop(&mut self) {
        self.0.inputs.borrow_mut().pop();
    }
}

impl Exprs<'_> {
    pub(super) fn aggregate(&mut self, agg: LAgg) -> Result<LExpr, SqlError> {
        let width = self.columns.fields.len();
        let Some(aggs) = self.aggs.as_deref_mut() else {
            return Err(SqlError::AggregateNotAllowed(self.clause));
        };
        if self.columns.references.outer_only() {
            return Err(unsupported("outer-level aggregates"));
        }
        let ty = agg.ty();
        let index = aggs.iter().position(|a| *a == agg).unwrap_or_else(|| {
            aggs.push(agg);
            aggs.len() - 1
        });
        Ok(LExpr::Column { index: width + index, ty })
    }
}
