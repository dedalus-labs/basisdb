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

pub(crate) use access::candidates;

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};

use basisdb_mvcc::txn::prefix_range;
use basisdb_mvcc::{KeyValue, Value};
use sqlparser::ast::{
    BinaryOperator, CreateIndex, Expr, ObjectName, ObjectType, OrderBySort, Statement,
    Value as SqlValue,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::SqlError;
use crate::bind::{ident_name, object_name};
use crate::catalog::TableDesc;
use crate::kv::keys;
use crate::logical::LType;
use crate::rows::RowError;
use crate::write::Plan;

const CATALOG: &[u8] = b"sql/i/";
const ENTRIES: &[u8] = b"sql/x/";

pub(crate) fn parse(sql: &str) -> Result<Vec<Statement>, SqlError> {
    parse_sql(sql).map(|(statements, _)| statements)
}

/// Concurrent indexes must run alone, outside explicit or implicit blocks.
pub(crate) fn parse_wire(sql: &str, in_transaction: bool) -> Result<Vec<Statement>, SqlError> {
    let (statements, concurrent_drop) = parse_sql(sql)?;
    if (in_transaction || statements.len() > 1)
        && (concurrent_drop
            || statements
                .iter()
                .any(|s| matches!(s, Statement::CreateIndex(index) if index.concurrently)))
    {
        return Err(crate::error::unsupported("concurrent index DDL inside a transaction"));
    }
    Ok(statements)
}

/// sqlparser recognizes CONCURRENTLY on CREATE INDEX but lacks it on DROP.
/// Normalize only the three opening keywords, preserving literals, quoted
/// identifiers, comments and source positions.
fn parse_sql(sql: &str) -> Result<(Vec<Statement>, bool), SqlError> {
    let dialect = PostgreSqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| SqlError::Syntax(e.to_string()))?;
    let mut concurrent_drop = false;
    let mut expected = Keyword::DROP;
    tokens.retain(|t| {
        expected = match &t.token {
            Token::Whitespace(_) => return true,
            Token::SemiColon => Keyword::DROP,
            Token::Word(word) if word.keyword == expected => match expected {
                Keyword::DROP => Keyword::INDEX,
                Keyword::INDEX => Keyword::CONCURRENTLY,
                Keyword::CONCURRENTLY => {
                    concurrent_drop = true;
                    expected = Keyword::NoKeyword;
                    return false;
                }
                _ => Keyword::NoKeyword,
            },
            _ => Keyword::NoKeyword,
        };
        true
    });
    Parser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map(|statements| (statements, concurrent_drop))
        .map_err(|e| SqlError::Syntax(e.to_string()))
}

fn metadata_key(name: &str) -> Vec<u8> {
    [CATALOG, name.as_bytes()].concat()
}

pub(crate) fn exists(plan: &mut Plan<'_>, name: &str) -> Result<bool, RowError> {
    let Some(record) = plan.get(metadata_key(name)) else { return Ok(false) };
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
            let name = identifier(name)?;
            match plan.get(metadata_key(&name)) {
                Some(record) => remove(plan, &record),
                None if *if_exists => Ok(()),
                None => Err(RowError::UndefinedTable(name)),
            }
        }
        _ => Err(RowError::Unsupported(statement.to_string())),
    }
}

fn build(plan: &mut Plan<'_>, create: &CreateIndex) -> Result<(), RowError> {
    let CreateIndex {
        name: Some(name),
        table_name,
        using: None,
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

    let name = identifier(name)?;
    let table = plan.require_table(&identifier(table_name)?)?;
    if exists(plan, &name)? || plan.describe(&name)?.is_some() {
        if *if_not_exists {
            return Ok(());
        }
        return Err(RowError::DuplicateTable(name));
    }
    let mut fields = Vec::with_capacity(columns.len());
    for field in columns {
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
        fields.push(if desc {
            Value::List(vec![column, Value::Str("desc".into())])
        } else {
            column
        });
    }

    let filter = if let Some(expr) = predicate {
        let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = expr else {
            return Err(RowError::Unsupported(expr.to_string()));
        };
        let (Expr::Identifier(id), Expr::Value(lit)) = (&**left, &**right) else {
            return Err(RowError::Unsupported(expr.to_string()));
        };
        let SqlValue::SingleQuotedString(value) = &lit.value else {
            return Err(RowError::Unsupported(expr.to_string()));
        };
        Value::List(vec![Value::Str(ident_name(id)), Value::Str(value.clone())])
    } else {
        Value::Null
    };
    let metadata = Value::Map(BTreeMap::from([
        ("table".into(), Value::Str(table.name.clone())),
        ("columns".into(), Value::List(fields)),
        ("unique".into(), Value::Bool(*unique)),
        ("filter".into(), filter),
    ]));
    let index = Index::bind(&name, &table, &metadata)?;
    // A free name owns no entries. This scan's range compare also covers
    // every entry the build writes, so the build pays one compare per row.
    if !plan.scan(prefix_range(index.prefix())).is_empty() {
        return Err(RowError::Corrupt(format!("entries without an index {name}")));
    }
    for (kv, row) in plan.read(&table, None)? {
        // Deletions are invisible to the range's "nothing newer" check.
        plan.get(kv.key.clone());
        if let Some((entry, value)) = index.entry(&kv.key, Some(&row))?
            && !plan.put_scanned(entry, value)
        {
            return Err(RowError::UniqueIndex(name));
        }
    }
    plan.put(metadata_key(&name), metadata, None);
    Ok(())
}

fn index_name(record: &KeyValue) -> Result<&str, RowError> {
    std::str::from_utf8(&record.key[CATALOG.len()..])
        .map_err(|_| RowError::Corrupt("invalid index name".into()))
}

fn remove(plan: &mut Plan<'_>, record: &KeyValue) -> Result<(), RowError> {
    let name = index_name(record)?;
    let start = [ENTRIES, name.as_bytes(), &[0]].concat();
    let end = [ENTRIES, name.as_bytes(), &[1]].concat();
    plan.delete_range((Included(start), Excluded(end)));
    plan.delete(record);
    Ok(())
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
    for record in plan.scan((Included(CATALOG.to_vec()), Excluded(b"sql/i0".to_vec()))) {
        if owner(&record)? == table {
            plan.get(record.key.clone());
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

struct Index {
    name: String,
    unique: bool,
    columns: Vec<usize>,
    descending: Vec<bool>,
    suffix: Vec<usize>,
    hidden: bool,
    filter: Option<(usize, Value)>,
}

impl Index {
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
        let mut descending = Vec::with_capacity(columns.len());
        let columns = columns
            .iter()
            .map(|key| {
                let (name, desc) = match key {
                    Value::Str(_) => (key, false),
                    Value::List(parts) => match parts.as_slice() {
                        [name, Value::Str(order)] if order == "desc" => (name, true),
                        _ => return Err(invalid()),
                    },
                    _ => return Err(invalid()),
                };
                descending.push(desc);
                column(name)
            })
            .collect::<Result<Vec<_>, _>>()?;
        for &pos in &columns {
            if table.columns[pos].ty != LType::Text && !table.columns[pos].ty.is_integer() {
                return Err(RowError::Unsupported(format!("index on {}", table.columns[pos].ty)));
            }
        }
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
            name: name.to_owned(),
            unique: *unique,
            columns,
            descending,
            suffix,
            filter,
            hidden: table.primary_key.is_empty(),
        })
    }

    fn prefix(&self) -> Vec<u8> {
        [ENTRIES, self.name.as_bytes(), &[0]].concat()
    }

    /// An enforced unique key stores the row key. Other entries include
    /// any remaining primary-key fields so equal values can coexist, including NULLs.
    fn entry(
        &self,
        key: &[u8],
        row: Option<&[Value]>,
    ) -> Result<Option<(Vec<u8>, Value)>, RowError> {
        let Some(row) = row else { return Ok(None) };
        if let Some((i, expected)) = &self.filter
            && row[*i] != *expected
        {
            return Ok(None);
        }
        let mut out = self.prefix();
        let mut enforce = self.unique;
        for (&i, &desc) in self.columns.iter().zip(&self.descending) {
            enforce &= row[i] != Value::Null;
            keys::append_ordered(&mut out, &row[i], desc)?;
        }
        let value = if enforce {
            Value::Bytes(key.to_vec())
        } else {
            if self.hidden {
                out.extend_from_slice(key);
            }
            for &i in &self.suffix {
                keys::append_key(&mut out, &row[i])?;
            }
            Value::Null
        };
        Ok(Some((out, value)))
    }

    fn replace(
        &self,
        plan: &mut Plan<'_>,
        key: &[u8],
        old: Option<&[Value]>,
        new: Option<&[Value]>,
    ) -> Result<(), RowError> {
        let before = self.entry(key, old)?;
        let after = self.entry(key, new)?;
        if before == after {
            return Ok(());
        }
        if let Some((old, owner)) = before {
            let found =
                plan.get(old).filter(|seen| seen.record.value == owner).ok_or_else(|| {
                    RowError::Corrupt(format!("missing or misowned key in {}", self.name))
                })?;
            plan.delete(&found);
        }
        if let Some((next, value)) = after {
            if plan.get(next.clone()).is_some() {
                return Err(RowError::UniqueIndex(self.name.clone()));
            }
            plan.put(next, value, None);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::parse_wire;

    #[test]
    fn require_autocommit_for_concurrent_ddl() {
        for sql in [
            "DROP /* retained */ INDEX CONCURRENTLY IF EXISTS rev",
            "CREATE INDEX CONCURRENTLY rev ON t (id)",
        ] {
            assert!(parse_wire(sql, false).is_ok());
            assert!(parse_wire(sql, true).is_err());
            assert!(parse_wire(&format!("BEGIN; {sql}"), false).is_err());
        }
        assert!(parse_wire(r#"DROP INDEX "concurrently""#, true).is_ok());
        assert!(parse_wire("SELECT 'DROP INDEX CONCURRENTLY a;'", true).is_ok());
    }
}
