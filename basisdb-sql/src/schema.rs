//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Schema mutations share the row transaction and publish atomically.
use crate::bind::{ddl::bind_column, relation_name};
use crate::catalog::{ColumnDefault, TableDesc};
use crate::kv::{Kv, keys};
use crate::rows::RowError;
use crate::serve::ServeError;
use crate::session::{Output, Tag};
use crate::write::{Batch, Plan};
use crate::{Error, SqlError, index};
use basisdb_mvcc::Value;
use sqlparser::ast::{AlterTable, AlterTableOperation, ObjectType, Statement};

pub(crate) fn ddl(
    plan: &mut Plan<'_>,
    statement: &Statement,
) -> Result<Option<Output>, ServeError> {
    let tag = match statement {
        Statement::Truncate(t)
            if t.partitions.is_none()
                && t.on_cluster.is_none()
                && !t.if_exists
                && t.cascade.is_none()
                && !matches!(t.identity, Some(sqlparser::ast::TruncateIdentityOption::Restart)) =>
        {
            let [target] = t.table_names.as_slice() else {
                return Err(RowError::Unsupported("truncating multiple tables".into()).into());
            };
            let name = relation_name(&target.name).map_err(Error::from)?;
            plan.require_table(&name)?;
            index::truncate(plan, &name)?;
            Tag::Truncate
        }
        Statement::CreateIndex(_) => {
            index::ddl(plan, statement)?;
            Tag::CreateIndex
        }
        Statement::Drop { object_type: ObjectType::Index, .. } => {
            index::ddl(plan, statement)?;
            Tag::DropIndex
        }
        Statement::AlterTable(AlterTable {
            name,
            operations,
            if_exists: false,
            only: false,
            location: None,
            on_cluster: None,
            table_type: None,
            end_token: _,
        }) => {
            let name = relation_name(name).map_err(Error::from)?;
            let key = keys::descriptor(&name);
            let seen =
                plan.get(key.clone())?.ok_or_else(|| RowError::UndefinedTable(name.clone()))?;
            let mut desc = keys::decode_descriptor(&seen.record.value)?;
            let start = desc.columns.len();
            for op in operations {
                let AlterTableOperation::AddColumn {
                    column_def,
                    if_not_exists: false,
                    column_position: None,
                    ..
                } = op
                else {
                    return Err(RowError::Unsupported(op.to_string()).into());
                };
                let (column, primary) = bind_column(column_def).map_err(Error::from)?;
                if matches!(column.default, Some(ColumnDefault::Generated(_))) {
                    return Err(RowError::Unsupported(
                        "adding a stored expression to an existing table".into(),
                    )
                    .into());
                }
                if column_def
                    .options
                    .iter()
                    .any(|o| matches!(o.option, sqlparser::ast::ColumnOption::Unique(_)))
                {
                    return Err(RowError::Unsupported(
                        "adding a unique column to an existing table".into(),
                    )
                    .into());
                }
                if primary || column.default == Some(ColumnDefault::Identity) {
                    return Err(
                        RowError::Unsupported("adding a primary key or identity".into()).into()
                    );
                }
                if desc.columns.iter().any(|c| c.name == column.name) {
                    return Err(Error::from(SqlError::DuplicateColumn(column.name)).into());
                }
                desc.columns.push(column);
            }
            // A missing map field already means NULL. Backfill non-null
            // defaults in the same commit so readers see one coherent schema.
            if desc.columns[start..].iter().any(|c| c.not_null || c.default.is_some()) {
                for row in plan.scan(keys::rows(&name))? {
                    let mut values = keys::decode_row(&desc, &row.record.value)?;
                    for (idx, slot) in values.iter_mut().enumerate().skip(start) {
                        *slot = default_value(&desc, idx, plan.timestamp())?;
                    }
                    crate::write::check_row(&desc, &mut values)?;
                    plan.put(row.key.clone(), keys::encode_row(&desc, &values), Some(&row));
                }
            }
            plan.put(key, keys::encode_descriptor(&desc)?, Some(&seen));
            Tag::AlterTable
        }
        _ => return Ok(None),
    };
    Ok(Some(Output::Done { tag }))
}

pub(crate) fn identity_key(table: &str, index: usize) -> Vec<u8> {
    format!("sql/s/{table}/{index}").into_bytes()
}

/// Decode a reservation high-water mark. Descriptors written before
/// counters were created eagerly have no key until the first reservation.
pub(crate) fn identity_last(value: Option<&Value>) -> Result<i64, RowError> {
    match value {
        None => Ok(0),
        Some(Value::Int(n)) if *n >= 0 => Ok(*n),
        _ => Err(RowError::Corrupt("invalid identity counter".into())),
    }
}

/// Allocate exactly the omitted values of one INSERT. A published sequence
/// advances in its own transaction, so aborting the row writes cannot reuse
/// a value already observed by another session. Unpublished DDL owns its
/// counter until CREATE TABLE itself commits.
pub(crate) async fn reserve(
    db: &impl Kv,
    plan: &mut Plan<'_>,
    desc: &TableDesc,
    rows: &mut [Vec<Option<Value>>],
) -> Result<(), ServeError> {
    if rows.len() > crate::MAX_STATEMENT_ROWS {
        return Err(
            RowError::TooManyRows { rows: rows.len(), limit: crate::MAX_STATEMENT_ROWS }.into()
        );
    }
    for (index, column) in desc.columns.iter().enumerate() {
        if column.default != Some(ColumnDefault::Identity) {
            continue;
        }
        let count = rows.iter().filter(|row| row[index].is_none()).count();
        if count == 0 {
            continue;
        }
        let key = identity_key(&desc.name, index);
        let count = i64::try_from(count).map_err(|_| RowError::Overflow(column.name.clone()))?;
        let advance = |reservation: &mut Plan<'_>| -> Result<i64, RowError> {
            let seen = reservation.get(key.clone())?;
            let last = identity_last(seen.as_ref().map(|entry| &entry.record.value))?;
            let high =
                last.checked_add(count).ok_or_else(|| RowError::Overflow(column.name.clone()))?;
            column.ty.check_integer(high)?;
            reservation.put(key.clone(), Value::Int(high), seen.as_ref());
            Ok(last)
        };
        let mut last = if plan.pending(&key) {
            advance(plan)?
        } else {
            let table = keys::descriptor(&desc.name);
            let original = plan.snapshot().get(&table)?.ok_or(RowError::Conflict)?.mod_revision;
            let mut attempts = 0;
            loop {
                let pin = db.snapshot().await?;
                let mut separate = Batch::default();
                let mut allocation = Plan::new(pin.as_ref(), &mut separate, false);
                if allocation.get(table.clone())?.is_none_or(|v| v.mod_revision != original) {
                    return Err(RowError::Conflict.into());
                }
                let prior = advance(&mut allocation)?;
                // Only a known compare miss is safe to retry. An ambiguous
                // commit must surface to the caller.
                match crate::session::commit(db, separate).await {
                    Ok(()) => break prior,
                    Err(ServeError::Rows(RowError::Conflict)) if attempts < 16 => {
                        attempts += 1;
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        for row in rows.iter_mut().filter(|row| row[index].is_none()) {
            last += 1;
            row[index] = Some(Value::Int(last));
        }
    }
    Ok(())
}

pub(crate) fn default_value(
    desc: &TableDesc,
    index: usize,
    timestamp: i64,
) -> Result<Value, RowError> {
    let column = &desc.columns[index];
    Ok(match &column.default {
        None if column.not_null => {
            return Err(RowError::NotNull {
                table: desc.name.clone(),
                column: column.name.clone(),
            });
        }
        None | Some(ColumnDefault::Generated(_)) => Value::Null,
        Some(ColumnDefault::Text(s) | ColumnDefault::Bit(s)) => Value::Str(s.clone()),
        Some(ColumnDefault::Now) if column.ty == crate::logical::LType::Text => {
            let s = crate::settings::current();
            let text =
                crate::temporal::format_timestamp_with(timestamp, s.style, s.order, Some(&s.zone))
                    .map_err(SqlError::from)?;
            Value::Str(text)
        }

        Some(ColumnDefault::Now) => Value::Int(timestamp),
        Some(ColumnDefault::Identity) => {
            return Err(RowError::Corrupt("missing identity allocation".into()));
        }
    })
}
