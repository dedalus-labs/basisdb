//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Derive names and attributes from the transaction's visible descriptors.

mod dependencies;
mod sequence;
use super::{
    Bool, CATALOG, Int, Null, OWNER, PUBLIC, RowError, Rows, Str, Value, schema::RELATIONS, types,
};
use crate::catalog::{ColumnDefault, ColumnDesc, TableDesc};
use crate::{index, kv::keys, write::Plan};
pub(crate) use sequence::lookup as lookup_sequence;
use std::collections::BTreeSet;

pub(super) struct Objects {
    tables: Vec<TableDesc>,
    views: Vec<crate::view::View>,
    indexes: Vec<Index>,
    sequences: Vec<sequence::Sequence>,
}

struct Index {
    table: String,
    name: String,
    kind: index::Kind,
    hashed: bool,
    keys: Vec<(ColumnDesc, bool)>,
    positions: Vec<i16>,
    predicate: String,
}

impl Index {
    fn row(&self) -> Result<Vec<Value>, RowError> {
        let count = i16::try_from(self.positions.len())
            .map_err(|_| RowError::Overflow("index width".into()))?;
        let keys = self.positions.iter().map(ToString::to_string).collect::<Vec<_>>().join(" ");
        Ok(vec![
            Int(object_id(&self.name)),
            Int(object_id(&self.table)),
            Bool(self.kind == index::Kind::Primary),
            Bool(self.kind.is_unique()),
            Bool(false),
            Bool(true),
            Bool(false),
            Str(keys),
            Null,
            Int(count.into()),
            Int(count.into()),
            Bool(false),
            Bool(true),
        ])
    }

    fn definition(&self) -> String {
        let unique = if self.kind.is_unique() { "UNIQUE " } else { "" };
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

fn positions(columns: &[usize]) -> Result<Vec<i16>, RowError> {
    columns
        .iter()
        .map(|index| {
            i16::try_from(index + 1).map_err(|_| RowError::Overflow("key position".into()))
        })
        .collect()
}

fn relation(
    name: &str,
    fixed: Option<i64>,
    kind: &str,
    indexed: bool,
    method: i64,
    width: usize,
) -> Result<Vec<Value>, RowError> {
    let id = fixed.unwrap_or_else(|| object_id(name));
    let namespace = if fixed.is_some() { CATALOG } else { PUBLIC };
    let reltype = if matches!(kind, "i" | "S") || fixed.is_some() { 0 } else { id };
    let width = i16::try_from(width).map_err(|_| RowError::Overflow("relation width".into()))?;
    Ok(vec![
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
        Str(if kind == "r" { "d" } else { "n" }.into()),
        Int(method),
        Int(0),
        Null,
        Int(OWNER),
        Int(reltype),
        // No page statistics or heap transaction IDs exist in this engine.
        Int(0),
        Value::Float(basisdb_mvcc::OrderedF64::new(-1.0)),
        Int(0),
        Int(0),
        Null,
        Int(0),
        Null,
        Bool(true),
        Int(0),
        Int(width.into()),
    ])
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
                    kind: index::Kind::Primary,
                    hashed: false,
                    positions: positions(&desc.primary_key)?,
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
                kind: index.kind,
                hashed: index.hashed,
                positions: positions(&index.columns)?,
                keys: columns,
                predicate,
            });
        }
        let views = crate::view::catalog(plan)?;
        let sequences = tables.iter().flat_map(sequence::Sequence::owned_by).collect::<Vec<_>>();
        let mut ids = BTreeSet::new();
        for name in tables
            .iter()
            .map(|t| &t.name)
            .chain(indexes.iter().map(|i| &i.name))
            .chain(views.iter().map(|v| &v.name))
            .chain(sequences.iter().map(|s| &s.name))
        {
            if !ids.insert(object_id(name)) {
                return Err(RowError::Unsupported(format!("conflicting catalog OID for {name}")));
            }
        }
        Ok(Self { tables, views, indexes, sequences })
    }

    fn classes(&self) -> Result<Rows, RowError> {
        let mut rows = vec![];
        for catalog in RELATIONS {
            if let Some(id) = catalog.oid {
                rows.push(relation(
                    catalog.name,
                    Some(id),
                    "r",
                    false,
                    2,
                    catalog.columns.len() - 1,
                )?);
            }
        }
        for table in &self.tables {
            let indexed = self.indexes.iter().any(|i| i.table == table.name);
            rows.push(relation(&table.name, None, "r", indexed, 2, table.columns.len())?);
        }
        for sequence in &self.sequences {
            rows.push(relation(&sequence.name, None, "S", false, 0, sequence::columns().len())?);
        }
        for view in &self.views {
            rows.push(relation(&view.name, None, "v", false, 0, view.columns.len())?);
        }
        for index in &self.indexes {
            let method = if index.hashed { 405 } else { 403 };
            rows.push(relation(&index.name, None, "i", false, method, index.keys.len())?);
        }
        Ok(rows)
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
                        Str(crate::settings::current().role),
                        Str(view.definition.clone()),
                    ]
                })
                .collect(),
            "pg_class" => self.classes()?,
            "pg_type" => self.types(),
            "pg_depend" => self.dependencies()?,
            "pg_rewrite" => self.rules(),
            "pg_sequence" => {
                self.sequences.iter().map(sequence::Sequence::row).collect::<Result<_, _>>()?
            }
            "pg_attribute" | "pg_attrdef" => self.attributes(table == "pg_attrdef")?,
            "pg_index" => self.indexes.iter().map(Index::row).collect::<Result<_, _>>()?,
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
                .filter(|i| i.kind.is_constraint())
                .map(|i| {
                    vec![
                        Int(object_id(&i.name)),
                        Int(object_id(&i.table)),
                        Int(object_id(&i.name)),
                        Str(if i.kind == index::Kind::Primary { "p" } else { "u" }.into()),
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
        for index in self.indexes.iter().filter(|i| i.kind.is_constraint()) {
            for (position, (column, _)) in index.keys.iter().enumerate() {
                let ordinal = i64::try_from(position + 1)
                    .map_err(|_| RowError::Overflow("key ordinal".into()))?;
                rows.push(vec![
                    Str(index.name.clone()),
                    Str("public".into()),
                    Str(index.table.clone()),
                    Str(column.name.clone()),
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
                        rows.push(vec![
                            oid.clone(),
                            number,
                            Str(text),
                            Int(dependencies::default_id(name, &col.name)),
                        ]);
                    }
                    continue;
                }
                rows.push(attribute(oid.clone(), number, col, false));
            }
        }
        // Indexes are relations, with columns numbered by key order.
        if !defaults {
            for relation in RELATIONS {
                let Some(id) = relation.oid else { continue };
                for (idx, &(column, ty)) in relation.columns.iter().enumerate() {
                    if column == "tableoid" {
                        continue;
                    }
                    let number = i64::try_from(idx + 1)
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
            for sequence in &self.sequences {
                let oid = Int(object_id(&sequence.name));
                for (position, column) in (1_i64..).zip(sequence::columns()) {
                    rows.push(attribute(oid.clone(), Int(position), &column, false));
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
    let layout = types::layout(&ty);
    let generated =
        if !index && matches!(col.default, Some(ColumnDefault::Generated(_))) { "s" } else { "" };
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
        Str(generated.into()),
        Bool(false),
        Int(-1),
        Str(layout.storage.into()),
        Int(layout.length),
        Str(layout.alignment.into()),
        Bool(true),
        Null,
        Null,
        Str(String::new()),
        Bool(false),
        Null,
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
