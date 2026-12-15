//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Derive dependencies from the owning descriptors. A primary index is
//! internal to its constraint, while secondary indexes depend on columns.

use super::{Bool, Int, Objects, RowError, Rows, Str, Value, object_id, types};
use crate::catalog::ColumnDefault;

const CLASS: i64 = 1259;
const NAMESPACE: i64 = 2615;
const TYPE: i64 = 1247;
const CONSTRAINT: i64 = 2606;
const DEFAULT: i64 = 2604;
const REWRITE: i64 = 2618;

fn dependency(object: (i64, i64), target: (i64, i64, i64), kind: &str) -> Vec<Value> {
    vec![
        Int(object.0),
        Int(object.1),
        Int(0),
        Int(target.0),
        Int(target.1),
        Int(target.2),
        Str(kind.into()),
    ]
}

pub(super) fn default_id(name: &str, column: &str) -> i64 {
    object_id(&format!("{name}\0{column}"))
}

impl Objects {
    pub(super) fn dependencies(&self) -> Result<Rows, RowError> {
        let mut rows = vec![];
        for table in &self.tables {
            let id = object_id(&table.name);
            rows.push(dependency((CLASS, id), (NAMESPACE, super::PUBLIC, 0), "n"));
            rows.push(dependency((TYPE, id), (CLASS, id, 0), "i"));
            for (index, col) in table.columns.iter().enumerate() {
                if types::expression(col).is_some() {
                    let field = i64::try_from(index + 1)
                        .map_err(|_| RowError::Overflow("column number".into()))?;
                    rows.push(dependency(
                        (DEFAULT, default_id(&table.name, &col.name)),
                        (CLASS, id, field),
                        "a",
                    ));
                }
            }
        }
        for index in &self.indexes {
            let id = object_id(&index.name);
            let parent = object_id(&index.table);
            let class = if index.kind.is_constraint() {
                rows.push(dependency((CLASS, id), (CONSTRAINT, id, 0), "i"));
                CONSTRAINT
            } else {
                CLASS
            };
            for &key in &index.positions {
                rows.push(dependency((class, id), (CLASS, parent, i64::from(key)), "a"));
            }
        }
        for view in &self.views {
            let id = object_id(&view.name);
            rows.push(dependency((CLASS, id), (NAMESPACE, super::PUBLIC, 0), "n"));
            rows.push(dependency((TYPE, id), (CLASS, id, 0), "i"));
            rows.push(dependency((REWRITE, id), (CLASS, id, 0), "i"));
            if let Some(base) = &view.base {
                rows.push(dependency((REWRITE, id), (CLASS, object_id(base), 0), "n"));
            }
        }
        Ok(rows)
    }

    pub(super) fn rules(&self) -> Rows {
        self.views
            .iter()
            .map(|view| {
                let id = Int(object_id(&view.name));
                vec![
                    id.clone(),
                    Str("_RETURN".into()),
                    id,
                    Str("1".into()),
                    Bool(true),
                    Str("O".into()),
                ]
            })
            .collect()
    }

    pub(super) fn sequences(&self) -> Result<Rows, RowError> {
        // Identity reservations live in a counter on the owning table. An
        // external sequence dump needs its current state, which cannot yet
        // be represented as a standalone SQL sequence.
        if self.tables.iter().any(|table| {
            table.columns.iter().any(|col| col.default == Some(ColumnDefault::Identity))
        }) {
            return Err(RowError::Unsupported(
                "exporting identity counters as standalone sequences".into(),
            ));
        }
        Ok(Vec::new())
    }

    pub(super) fn types(&self) -> Rows {
        let mut rows = types::all();
        for name in self.tables.iter().map(|t| &t.name).chain(self.views.iter().map(|v| &v.name)) {
            rows.push(types::composite(name, object_id(name)));
        }
        rows
    }
}
