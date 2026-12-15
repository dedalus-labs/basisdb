//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Derive names and attributes from the transaction's visible descriptors.

use super::{Bool, CATALOG, Int, Null, PUBLIC, RELATIONS, RowError, Rows, Str, Value, types};
use crate::catalog::{ColumnDefault, ColumnDesc, TableDesc};
use crate::{index, kv::keys, write::Plan};
use std::collections::BTreeSet;

pub(super) struct Objects {
    tables: Vec<TableDesc>,
    views: Vec<crate::view::View>,
    indexes: Vec<Index>,
}

struct Index {
    table: String,
    name: String,
    primary: bool,
    hashed: bool,
    unique: bool,
    keys: Vec<(ColumnDesc, bool)>,
    predicate: String,
}

impl Index {
    fn definition(&self) -> String {
        let unique = if self.unique { "UNIQUE " } else { "" };
        let keys = self
            .keys
            .iter()
            .map(|(column, descending)| {
                let mut name = identifier(&column.name);
                if *descending {
                    name.push_str(" DESC");
                }
                name
            })
            .collect::<Vec<_>>();
        format!(
            "CREATE {unique}INDEX {} ON public.{} USING {} ({}){}",
            identifier(&self.name),
            identifier(&self.table),
            if self.hashed { "hash" } else { "btree" },
            keys.join(", "),
            self.predicate
        )
    }
}

pub(crate) fn identifier(name: &str) -> String {
    let simple = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '$');
    if simple
        && let sqlparser::tokenizer::Token::Word(word) =
            sqlparser::tokenizer::Token::make_word(name, None)
        && !sqlparser::keywords::RESERVED_FOR_COLUMN_ALIAS.contains(&word.keyword)
        && !sqlparser::keywords::RESERVED_FOR_TABLE_ALIAS.contains(&word.keyword)
    {
        name.to_owned()
    } else {
        sqlparser::ast::Ident::with_quote('"', name).to_string()
    }
}

pub(super) fn object_id(name: &str) -> i64 {
    // Keep user identifiers out of PostgreSQL's reserved range. Resolution
    // checks for collisions rather than describing the wrong relation.
    let [a, b, c, d, ..] = twox_hash::XxHash3_64::oneshot(name.as_bytes()).to_be_bytes();
    i64::from(u32::from_be_bytes([a, b, c, d]) % 2_147_467_647) + 16_384
}

fn class(name: &str, kind: &str, indexed: bool, method: i64) -> Vec<Value> {
    relation(name, object_id(name), PUBLIC, kind, indexed, method)
}

fn relation(
    name: &str,
    id: i64,
    namespace: i64,
    kind: &str,
    indexed: bool,
    method: i64,
) -> Vec<Value> {
    vec![
        Int(id),
        Int(namespace),
        Str(name.into()),
        Str(kind.into()),
        Int(0),
        Bool(indexed),
        Bool(kind == "v"),
        Bool(false),
        Bool(false),
        Bool(false),
        Bool(false),
        Int(0),
        Int(0),
        Str("p".into()),
        Str("d".into()),
        Int(method),
        Int(0),
        Null,
        Null,
    ]
}

impl Objects {
    pub(super) fn load(plan: &mut Plan<'_>) -> Result<Self, RowError> {
        let mut tables = vec![];
        let mut indexes = vec![];
        for row in plan.scan(keys::descriptors())? {
            plan.observe(&row);
            let desc = keys::decode_descriptor(&row.record.value)?;
            if !desc.primary_key.is_empty() {
                let keys =
                    desc.primary_key.iter().map(|&i| (desc.columns[i].clone(), false)).collect();
                indexes.push(Index {
                    table: desc.name.clone(),
                    name: format!("{}_pkey", desc.name),
                    primary: true,
                    hashed: false,
                    unique: true,
                    keys,
                    predicate: String::new(),
                });
            }
            tables.push(desc);
        }
        for (desc, index) in index::metadata::all(plan, &tables)? {
            let columns = index
                .columns
                .iter()
                .zip(&index.descending)
                .map(|(&i, &descending)| (desc.columns[i].clone(), descending))
                .collect();
            let predicate = match index.filter {
                Some((i, value)) => {
                    format!(" WHERE ({} = {})", identifier(&desc.columns[i].name), literal(&value)?)
                }
                None => String::new(),
            };
            indexes.push(Index {
                table: desc.name.clone(),
                name: index.name,
                primary: false,
                hashed: index.hashed,
                unique: index.unique,
                keys: columns,
                predicate,
            });
        }
        let views = crate::view::catalog(plan)?;
        let mut ids = BTreeSet::new();
        for name in tables
            .iter()
            .map(|t| &t.name)
            .chain(indexes.iter().map(|i| &i.name))
            .chain(views.iter().map(|v| &v.name))
        {
            if !ids.insert(object_id(name)) {
                return Err(RowError::Unsupported(format!("conflicting catalog OID for {name}")));
            }
        }
        Ok(Self { tables, views, indexes })
    }

    pub(super) fn rows(&self, table: &str) -> Result<Rows, RowError> {
        Ok(match table {
            "pg_views" => self
                .views
                .iter()
                .map(|view| {
                    vec![
                        Str("public".into()),
                        Str(view.name.clone()),
                        Null,
                        Str(view.definition.clone()),
                    ]
                })
                .collect(),
            "pg_class" => RELATIONS
                .iter()
                .map(|&(oid, name)| relation(name, oid, CATALOG, "r", false, 2))
                .chain(self.tables.iter().map(|t| {
                    class(&t.name, "r", self.indexes.iter().any(|i| i.table == t.name), 2)
                }))
                .chain(self.views.iter().map(|v| class(&v.name, "v", false, 0)))
                .chain(
                    self.indexes
                        .iter()
                        .map(|i| class(&i.name, "i", false, if i.hashed { 405 } else { 403 })),
                )
                .collect(),
            "pg_attribute" | "pg_attrdef" => self.attributes(table == "pg_attrdef")?,
            "pg_index" => self
                .indexes
                .iter()
                .map(|i| {
                    vec![
                        Int(object_id(&i.name)),
                        Int(object_id(&i.table)),
                        Bool(i.primary),
                        Bool(i.unique),
                        Bool(false),
                        Bool(true),
                        Bool(false),
                    ]
                })
                .collect(),
            "pg_indexes" => self
                .indexes
                .iter()
                .map(|i| {
                    vec![
                        Str("public".into()),
                        Str(i.table.clone()),
                        Str(i.name.clone()),
                        Null,
                        Str(i.definition()),
                    ]
                })
                .collect(),
            "information_schema.key_column_usage" => self.key_columns()?,
            "pg_constraint" => self
                .indexes
                .iter()
                .filter(|i| i.primary)
                .map(|i| {
                    vec![
                        Int(object_id(&i.name)),
                        Int(object_id(&i.table)),
                        Int(object_id(&i.name)),
                        Str("p".into()),
                        Str(i.name.clone()),
                        Bool(false),
                        Bool(false),
                        Int(0),
                        Int(0),
                        Bool(false),
                    ]
                })
                .collect(),
            _ => return Err(RowError::Unsupported(format!("catalog relation {table}"))),
        })
    }

    fn key_columns(&self) -> Result<Rows, RowError> {
        let mut rows = vec![];
        for table in &self.tables {
            for (position, &index) in table.primary_key.iter().enumerate() {
                let ordinal = i64::try_from(position + 1)
                    .map_err(|_| RowError::Overflow("key ordinal".into()))?;
                rows.push(vec![
                    Str(format!("{}_pkey", table.name)),
                    Str("public".into()),
                    Str(table.name.clone()),
                    Str(table.columns[index].name.clone()),
                    Int(ordinal),
                    Str("public".into()),
                ]);
            }
        }
        Ok(rows)
    }

    fn attributes(&self, defaults: bool) -> Result<Rows, RowError> {
        let mut rows = vec![];
        let tables = self.tables.iter().map(|t| (&t.name, &t.columns));
        let views = self.views.iter().map(|v| (&v.name, &v.columns));
        for (name, columns) in tables.chain(views) {
            let oid = Int(object_id(name));
            for (idx, col) in columns.iter().enumerate() {
                let number = Int(i64::try_from(idx + 1)
                    .map_err(|_| RowError::Overflow("column number".into()))?);
                if defaults {
                    if let Some(text) = types::expression(col) {
                        rows.push(vec![oid.clone(), number, Str(text)]);
                    }
                    continue;
                }
                rows.push(attribute(oid.clone(), number, col, false));
            }
        }
        // Indexes are relations, with columns numbered by key order.
        if !defaults {
            for &(id, name) in RELATIONS {
                let columns = super::columns(name).ok_or_else(|| {
                    RowError::Corrupt(format!("missing catalog schema for {name}"))
                })?;
                for (position, &(column, ty)) in columns.iter().enumerate() {
                    let number = i64::try_from(position + 1)
                        .map_err(|_| RowError::Overflow("catalog column number".into()))?;
                    let desc = ColumnDesc {
                        name: column.to_owned(),
                        ty,
                        not_null: false,
                        default: None,
                        max_chars: None,
                    };
                    rows.push(attribute(Int(id), Int(number), &desc, false));
                }
            }
            for index in &self.indexes {
                let oid = Int(object_id(&index.name));
                for (idx, (column, _)) in index.keys.iter().enumerate() {
                    let number = Int(i64::try_from(idx + 1)
                        .map_err(|_| RowError::Overflow("index column number".into()))?);
                    rows.push(attribute(oid.clone(), number, column, true));
                }
            }
        }
        Ok(rows)
    }
}

fn attribute(oid: Value, number: Value, col: &ColumnDesc, index: bool) -> Vec<Value> {
    let (ty, modifier) = types::pg_type(col);
    let identity = if !index && col.default == Some(ColumnDefault::Identity) { "d" } else { "" };
    vec![
        oid,
        Str(col.name.clone()),
        Int(i64::from(ty.oid())),
        Int(modifier),
        number,
        Bool(!index && types::expression(col).is_some()),
        Bool(!index && col.not_null),
        Int(types::collation(&ty)),
        Str(identity.into()),
        Str(String::new()),
        Bool(false),
    ]
}

fn literal(value: &Value) -> Result<String, RowError> {
    match value {
        Value::Bool(b) => Ok(b.to_string()),
        Value::Str(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
        Value::Int(n) => Ok(n.to_string()),
        _ => Err(RowError::Unsupported("deparsing this partial index".into())),
    }
}
