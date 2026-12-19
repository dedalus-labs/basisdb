//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Row-valued and scalar list membership share SQL three-valued logic.

use super::{Exprs, cmp, input, is_compatible};
use crate::error::{SqlError, unsupported};
use crate::logical::{CmpOp, LExpr};
use sqlparser::ast::Expr;

impl Exprs<'_> {
    pub(super) fn in_list(&mut self, expr: &Expr, items: &[Expr]) -> Result<LExpr, SqlError> {
        // SQL row equality is a conjunction. Lowering a list of rows to
        // OR-of-AND keeps each pair together and preserves NULL under NOT IN.
        if let Expr::Tuple(fields) = expr {
            if !fields.iter().all(|field| matches!(field, Expr::Identifier(_))) {
                return Err(unsupported("row IN over non-column expressions"));
            }
            let mut rows = Vec::with_capacity(items.len());
            for item in items {
                let Expr::Tuple(values) = item else {
                    return Err(unsupported("a scalar in a row IN list"));
                };
                if fields.len() != values.len() {
                    return Err(SqlError::Syntax("Unequal row lengths in IN.".into()));
                }
                let mut tests = Vec::with_capacity(fields.len());
                for (field, value) in fields.iter().zip(values) {
                    let left = self.bind(field)?;
                    let right = self.bind_as(value, left.ty())?;
                    tests.push(cmp(CmpOp::Eq, left, right)?);
                }
                rows.push(LExpr::And(tests));
            }
            return Ok(LExpr::Or(rows));
        }
        let expr = self.bind(expr)?;
        let mut list = Vec::with_capacity(items.len());
        for item in items {
            let value = input::implicit(self.bind_as(item, expr.ty())?, expr.ty(), item)?;
            if !is_compatible(value.ty(), expr.ty()) {
                return Err(SqlError::Operator {
                    operator: "IN".into(),
                    operands: format!("{} and {}", expr.ty(), value.ty()),
                });
            }
            list.push(value);
        }
        Ok(LExpr::In(Box::new(expr), list))
    }
}
