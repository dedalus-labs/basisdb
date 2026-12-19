//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A secondary index has one catalog entry and a prefix of derived keys.
//! The build publishes both in a single optimistic transaction. A writer
//! checks the catalog and the builder checks the rows, so a racing pair
//! must either observe one another or conflict. This also serves CONCURRENTLY
//! without suspending writes for a separate backfill phase.

mod access;
mod cover;
mod entry;
pub(crate) use cover::ordered;
pub(crate) mod metadata;

pub(crate) use access::{candidates, explain};

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};

use crate::bind::{ident_name, object_name};
use crate::catalog::TableDesc;
use crate::kv::keys;
use crate::logical::LType;
use crate::rows::RowError;
use crate::write::Plan;
use basisdb_mvcc::txn::prefix_range;
use basisdb_mvcc::{KeyValue, Value};
use sqlparser::ast::{
    BinaryOperator, CreateIndex, Expr, IndexColumn, ObjectName, ObjectType, OrderBySort, Statement,
    Value as SqlValue,
};

const CATALOG: &[u8] = b"sql/i/";
const ENTRIES: &[u8] = b"sql/x/";

pub(crate) fn metadata_key(name: &str) -> Vec<u8> {
    [CATALOG, name.as_bytes()].concat()
}

pub(crate) fn exists(plan: &mut Plan<'_>, name: &str) -> Result<bool, RowError> {
    let Some(record) = plan.get(metadata_key(name))? else { return Ok(false) };
    owner(&record)?;
    Ok(true)
}

fn identifier(name: &ObjectName) -> Result<String, RowError> {
    let name = object_name(name).map_err(|e| RowError::Unsupported(e.to_string()))?;
    if name.is_empty() || name.len() > 63 || name.contains('\0') {
        return Err(RowError::Unsupported(format!("invalid relation name {name}")));
    }
    Ok(name)
}

pub(crate) fn ddl(plan: &mut Plan<'_>, statement: &Statement) -> Result<(), RowError> {
    match statement {
        Statement::CreateIndex(create) => build(plan, create),
        Statement::Drop {
            object_type: ObjectType::Index,
            names,
            if_exists,
            cascade: false,
            restrict: false,
            purge: false,
            temporary: false,
            table: None,
        } => {
            let [name] = names.as_slice() else {
                return Err(RowError::Unsupported("dropping multiple indexes".into()));
            };
            let name = crate::bind::relation_name(name)?;
            match plan.get(metadata_key(&name))? {
                Some(record) if matches!(&record.record.value,Value::Map(map) if map.get("constraint")==Some(&Value::Bool(true))) => {
                    Err(RowError::Unsupported(format!(
                        "cannot drop index {name} required by a constraint"
                    )))
                }
                Some(record) => remove(plan, &record),
                None if *if_exists => Ok(()),
                None => Err(RowError::UndefinedIndex(name)),
            }
        }
        _ => Err(RowError::Unsupported(statement.to_string())),
    }
}

fn implicit_name(table: &TableDesc, fields: &[Value], suffix: &str) -> Result<String, RowError> {
    let names = fields
        .iter()
        .map(|v| match v {
            Value::Str(s) => Ok(s.as_str()),
            Value::List(pair) => match pair.first() {
                Some(Value::Str(s)) => Ok(s.as_str()),
                _ => Err(RowError::Corrupt("invalid index key".into())),
            },
            _ => Err(RowError::Corrupt("invalid index key".into())),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let name = format!("{}_{}_{suffix}", table.name, names.join("_"));
    if name.len() > 63 {
        return Err(RowError::Unsupported("index name longer than 63 bytes".into()));
    }
    Ok(name)
}

fn build(plan: &mut Plan<'_>, create: &CreateIndex) -> Result<(), RowError> {
    let CreateIndex {
        name,
        table_name,
        using,
        columns,
        unique,
        concurrently: _,
        r#async: false,
        if_not_exists,
        include,
        nulls_distinct: None,
        with,
        predicate,
        index_options,
        alter_options,
    } = create
    else {
        return Err(RowError::Unsupported(create.to_string()));
    };
    if columns.is_empty()
        || !include.is_empty()
        || !with.is_empty()
        || !index_options.is_empty()
        || !alter_options.is_empty()
    {
        return Err(RowError::Unsupported(create.to_string()));
    }

    let table = plan.require_table(&crate::bind::relation_name(table_name)?)?;
    let mut fields =
        columns.iter().map(|field| bind_key(field, &table)).collect::<Result<Vec<_>, _>>()?;
    let name = match name {
        Some(name) => identifier(name)?,
        None => implicit_name(&table, &fields, "idx")?,
    };
    match using {
        None | Some(sqlparser::ast::IndexType::BTree) => {}
        Some(sqlparser::ast::IndexType::Hash)
            if !unique && fields.len() == 1 && columns[0].column.options.sort.is_none() =>
        {
            fields[0] = Value::List(vec![fields[0].clone(), Value::Str("hash".into())]);
        }
        _ => return Err(RowError::Unsupported(create.to_string())),
    }
    if exists(plan, &name)? || plan.describe(&name)?.is_some() || crate::view::exists(plan, &name)?
    {
        if *if_not_exists {
            return Ok(());
        }
        return Err(RowError::DuplicateTable(name));
    }
    let filter = predicate.as_ref().map(bind_predicate).transpose()?.unwrap_or(Value::Null);
    let rows = plan.read(&table, None)?;
    let kind = if *unique { Kind::Unique } else { Kind::Secondary };
    let mut fields = definition(&table, fields, kind, filter);
    // A stale size estimate can affect cost, never visibility.
    let count = i64::try_from(rows.len()).map_err(|_| RowError::Limit("index cardinality"))?;
    fields.insert("rows".into(), Value::Int(count));
    let metadata = Value::Map(fields);
    let index = Index::bind(&name, &table, &metadata)?;
    // A free name owns no entries. This scan's range compare also covers
    // every entry the build writes, so the build pays one compare per row.
    if !plan.scan(prefix_range(index.prefix()))?.is_empty() {
        return Err(RowError::Corrupt(format!("entries without an index {name}")));
    }
    for (kv, row) in rows {
        // Deletions are invisible to the range's "nothing newer" check.
        plan.observe(&kv);
        if let Some((entry, value)) = index.entry(&kv.key, Some(&row))?
            && !plan.put_scanned(entry, value)
        {
            return Err(index.duplicate(&row));
        }
    }
    plan.put(metadata_key(&name), metadata, None);
    Ok(())
}

fn bind_predicate(expr: &Expr) -> Result<Value, RowError> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = expr else {
        return Err(RowError::Unsupported(expr.to_string()));
    };
    let (Expr::Identifier(id), Expr::Value(lit)) = (&**left, &**right) else {
        return Err(RowError::Unsupported(expr.to_string()));
    };
    let SqlValue::SingleQuotedString(value) = &lit.value else {
        return Err(RowError::Unsupported(expr.to_string()));
    };
    Ok(Value::List(vec![Value::Str(ident_name(id)), Value::Str(value.clone())]))
}

fn definition(
    table: &TableDesc,
    fields: Vec<Value>,
    kind: Kind,
    filter: Value,
) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("constraint".into(), Value::Bool(kind.is_constraint())),
        ("table".into(), Value::Str(table.name.clone())),
        ("columns".into(), Value::List(fields)),
        ("unique".into(), Value::Bool(kind.is_unique())),
        ("filter".into(), filter),
    ])
}

/// CREATE TABLE has no pre-existing rows to backfill.
pub(crate) fn declare_unique(
    plan: &mut Plan<'_>,
    table: &TableDesc,
    columns: Vec<String>,
) -> Result<(), RowError> {
    let fields = columns.into_iter().map(Value::Str).collect::<Vec<_>>();
    let name = implicit_name(table, &fields, "key")?;
    if exists(plan, &name)? || plan.describe(&name)?.is_some() || crate::view::exists(plan, &name)?
    {
        return Err(RowError::DuplicateTable(name));
    }
    let metadata = Value::Map(definition(table, fields, Kind::UniqueConstraint, Value::Null));
    Index::bind(&name, table, &metadata)?;
    plan.put(metadata_key(&name), metadata, None);
    Ok(())
}

fn bind_key(field: &IndexColumn, table: &TableDesc) -> Result<Value, RowError> {
    let col = &field.column;
    let desc = match &col.options.sort {
        None | Some(OrderBySort::Asc) => false,
        Some(OrderBySort::Desc) => true,
        Some(_) => return Err(RowError::Unsupported(field.to_string())),
    };
    if col.options.nulls_first.is_some_and(|first| first != desc)
        || col.with_fill.is_some()
        || field.operator_class.is_some()
    {
        return Err(RowError::Unsupported(field.to_string()));
    }
    let expr = match &col.expr {
        Expr::Collate { expr, collation } if identifier(collation)? == "C" => expr.as_ref(),
        expr => expr,
    };
    let Expr::Identifier(id) = expr else {
        return Err(RowError::Unsupported(field.to_string()));
    };
    let field_name = ident_name(id);
    if matches!(col.expr, Expr::Collate { .. })
        && !table.columns.iter().any(|c| c.name == field_name && c.ty == LType::Text)
    {
        return Err(RowError::Unsupported(format!("collation on {field_name}")));
    }
    // A directional key must be unreadable to an older ascending-only decoder.
    let column = Value::Str(field_name);
    Ok(if desc { Value::List(vec![column, Value::Str("desc".into())]) } else { column })
}

fn index_name(record: &KeyValue) -> Result<&str, RowError> {
    std::str::from_utf8(&record.key[CATALOG.len()..])
        .map_err(|_| RowError::Corrupt("invalid index name".into()))
}

fn remove(plan: &mut Plan<'_>, record: &KeyValue) -> Result<(), RowError> {
    clear(plan, index_name(record)?)?;
    plan.delete(record);
    Ok(())
}

fn clear(plan: &mut Plan<'_>, name: &str) -> Result<(), RowError> {
    let start = [ENTRIES, name.as_bytes(), &[0]].concat();
    let end = [ENTRIES, name.as_bytes(), &[1]].concat();
    plan.delete_range((Included(start), Excluded(end)))
}

/// Keep all index definitions while deleting their entries atomically with the heap.
pub(crate) fn truncate(plan: &mut Plan<'_>, name: &str) -> Result<(), RowError> {
    for index in catalog(plan, name)? {
        clear(plan, index_name(&index)?)?;
    }
    plan.delete_range(keys::rows(name))
}

pub(crate) fn drop_table(plan: &mut Plan<'_>, name: &str) -> Result<(), RowError> {
    for record in catalog(plan, name)? {
        remove(plan, &record)?;
    }
    Ok(())
}

fn owner(record: &KeyValue) -> Result<&str, RowError> {
    let Value::Map(fields) = &record.record.value else {
        return Err(RowError::Corrupt("invalid index descriptor".into()));
    };
    let Some(Value::Str(owner)) = fields.get("table") else {
        return Err(RowError::Corrupt("index without a table".into()));
    };
    Ok(owner)
}

/// A range compare guards against newly created indexes. Point reads
/// protect each descriptor from a concurrent DROP.
fn catalog(plan: &mut Plan<'_>, table: &str) -> Result<Vec<KeyValue>, RowError> {
    let mut records = Vec::new();
    for record in metadata::scan(plan)? {
        if owner(&record)? == table {
            plan.observe(&record);
            records.push(record);
        }
    }
    Ok(records)
}

pub(crate) struct Indexes(Vec<Index>);

pub(crate) fn load(plan: &mut Plan<'_>, table: &TableDesc) -> Result<Indexes, RowError> {
    let mut indexes = vec![];
    for record in catalog(plan, &table.name)? {
        indexes.push(Index::bind(index_name(&record)?, table, &record.record.value)?);
    }
    Ok(Indexes(indexes))
}

impl Indexes {
    pub(crate) fn replace(
        &self,
        plan: &mut Plan<'_>,
        key: &[u8],
        old: Option<&[Value]>,
        new: Option<&[Value]>,
    ) -> Result<(), RowError> {
        for index in &self.0 {
            index.replace(plan, key, old, new)?;
        }
        Ok(())
    }
}

/// The catalog and the writer must agree about the source of uniqueness.
/// A standalone unique index cannot be restored as a table constraint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Kind {
    Primary,
    UniqueConstraint,
    Unique,
    Secondary,
}

impl Kind {
    pub(crate) fn is_constraint(self) -> bool {
        matches!(self, Self::Primary | Self::UniqueConstraint)
    }
    pub(crate) fn is_unique(self) -> bool {
        self != Self::Secondary
    }
}

pub(crate) struct Index {
    pub(crate) hashed: bool,
    pub(crate) name: String,
    pub(crate) kind: Kind,
    pub(crate) columns: Vec<usize>,
    pub(crate) descending: Vec<bool>,
    // Non-injective order keys need their original fields for projection.
    include: Vec<usize>,
    build_rows: Option<usize>,
    labels: Vec<String>,
    suffix: Vec<usize>,
    hidden: bool,
    pub(crate) filter: Option<(usize, Value)>,
}

impl Index {
    fn components(
        name: &str,
        table: &TableDesc,
        columns: &[Value],
        unique: bool,
        column: impl Fn(&Value) -> Result<usize, RowError>,
    ) -> Result<(Vec<usize>, Vec<bool>, bool), RowError> {
        let invalid = || RowError::Corrupt(format!("invalid index {name}"));
        let mut descending = Vec::with_capacity(columns.len());
        let mut hashed = false;
        let columns = columns
            .iter()
            .map(|key| {
                let (name, desc) = match key {
                    Value::Str(_) => (key, false),
                    Value::List(parts) => match parts.as_slice() {
                        [name, Value::Str(order)] if order == "desc" => (name, true),
                        [name, Value::Str(method)]
                            if method == "hash" && columns.len() == 1 && !unique =>
                        {
                            hashed = true;
                            (name, false)
                        }
                        _ => return Err(invalid()),
                    },
                    _ => return Err(invalid()),
                };
                descending.push(desc);
                column(name)
            })
            .collect::<Result<Vec<_>, _>>()?;
        for &pos in &columns {
            if !matches!(
                table.columns[pos].ty.base(),
                LType::Text
                    | LType::Interval
                    | LType::Oid
                    | LType::Real
                    | LType::Double
                    | LType::Uuid
                    | LType::Date
                    | LType::Time(_)
                    | LType::Timestamp
                    | LType::Timestamptz
                    | LType::Bit(_)
                    | LType::VarBit(_)
            ) && !table.columns[pos].ty.is_integer()
            {
                return Err(RowError::Unsupported(format!("index on {}", table.columns[pos].ty)));
            }
        }
        Ok((columns, descending, hashed))
    }

    fn bind(name: &str, table: &TableDesc, metadata: &Value) -> Result<Self, RowError> {
        let invalid = || RowError::Corrupt(format!("invalid index {name}"));
        let Value::Map(fields) = metadata else { return Err(invalid()) };
        let (Some(Value::List(columns)), Some(Value::Bool(unique)), Some(filter)) =
            (fields.get("columns"), fields.get("unique"), fields.get("filter"))
        else {
            return Err(invalid());
        };
        let column = |field: &Value| {
            let Value::Str(label) = field else { return Err(invalid()) };
            table.columns.iter().position(|c| c.name == *label).ok_or_else(|| {
                RowError::Unsupported(format!("index column {label} of {}", table.name))
            })
        };
        if columns.is_empty() {
            return Err(invalid());
        }
        let (columns, descending, hashed) =
            Self::components(name, table, columns, *unique, column)?;
        let filter = match filter {
            Value::Null => None,
            Value::List(pair) => {
                let [field, value @ Value::Str(_)] = pair.as_slice() else { return Err(invalid()) };
                let pos = column(field)?;
                if table.columns[pos].ty != LType::Text {
                    return Err(RowError::Unsupported(
                        "partial index requires a text column".into(),
                    ));
                }
                Some((pos, value.clone()))
            }
            _ => return Err(invalid()),
        };
        // Each primary-key field already present in the index is redundant
        // in its suffix. This matters for a wide key indexed in reverse order.
        let suffix = table.primary_key.iter().copied().filter(|i| !columns.contains(i)).collect();
        Ok(Self {
            include: columns
                .iter()
                .copied()
                .filter(|&i| !*unique && !hashed && table.columns[i].ty == LType::Interval)
                .collect(),
            build_rows: match fields.get("rows") {
                None => None,
                Some(Value::Int(n)) => Some(usize::try_from(*n).map_err(|_| invalid())?),
                _ => return Err(invalid()),
            },
            labels: columns.iter().map(|&i| table.columns[i].name.clone()).collect(),
            name: name.to_owned(),
            hashed,
            kind: match (unique, fields.get("constraint")) {
                (true, Some(Value::Bool(true))) => Kind::UniqueConstraint,
                (true, None | Some(Value::Bool(false))) => Kind::Unique,
                (false, None | Some(Value::Bool(false))) => Kind::Secondary,
                _ => return Err(invalid()),
            },
            columns,
            descending,
            suffix,
            filter,
            hidden: table.primary_key.is_empty(),
        })
    }
}
