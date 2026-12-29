//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The sides of an outer join are ordered. Track matches by occurrence,
//! since equal rows can each need their own null extension.

use super::RowError;
use super::execute::{Execution, Rows};
use crate::logical::{JoinKind, LExpr, Logical};
use basisdb_mvcc::Value;

// Bound the materialized result independently of join order.
pub(super) fn check_size(rows: usize, width: usize) -> Result<(), RowError> {
    if rows >= 4_194_304 / width.max(1) {
        return Err(RowError::Limit("materialized join cells"));
    }
    Ok(())
}

impl Execution<'_> {
    pub(super) fn join(
        &mut self,
        left: &Logical,
        right: &Logical,
        kind: JoinKind,
        on: &LExpr,
    ) -> Result<Rows, RowError> {
        let a = self.run(left)?;
        let once = match kind {
            JoinKind::Apply | JoinKind::OuterApply => None,
            _ => Some(self.run(right)?),
        };
        let mut out = Rows::new();
        let preserve_right = matches!(kind, JoinKind::Right | JoinKind::Full);
        let mut matched = vec![false; once.as_ref().map_or(0, Vec::len)];
        for mut row in a {
            let bound;
            let b = if let Some(rows) = &once {
                rows
            } else {
                bound = self.nested(right, &row)?;
                &bound
            };
            let mut hit = false;
            for (i, r) in b.iter().enumerate() {
                row.extend_from_slice(r);
                if self.eval(on, &row)? == Value::Bool(true) {
                    check_size(out.len(), row.len())?;
                    out.push(row.clone());
                    if preserve_right {
                        matched[i] = true;
                    }
                    hit = true;
                }
                row.truncate(left.width());
            }
            if !hit && matches!(kind, JoinKind::Left | JoinKind::Full | JoinKind::OuterApply) {
                row.resize(left.width() + right.width(), Value::Null);
                check_size(out.len(), row.len())?;
                out.push(row);
            }
        }
        if preserve_right && let Some(b) = once {
            for (row, hit) in b.into_iter().zip(matched) {
                if !hit {
                    let mut padded = vec![Value::Null; left.width()];
                    padded.extend(row);
                    check_size(out.len(), padded.len())?;
                    out.push(padded);
                }
            }
        }
        Ok(out)
    }
}
