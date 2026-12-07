//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Dataset identities and their durable descriptions.

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::Value;
use crate::keys::{
    self,
    Component::{Int, Str},
    InvalidKey,
};
use crate::txn::KeyRange;

/// The tenant served by the current single-tenant deployment.
pub const TENANT: i64 = 0;
pub const DATABASE: &str = "basisdb";
pub const SCHEMA: &str = "public";

pub fn next() -> Vec<u8> {
    keys::encode([Int(TENANT), Int(0)])
}

pub fn database() -> Vec<u8> {
    keys::encode([Int(TENANT), Int(1), Str(DATABASE)])
}

pub fn schema() -> Vec<u8> {
    keys::encode([Int(TENANT), Int(1), Str(DATABASE), Str(SCHEMA)])
}

pub fn name(name: &str) -> Vec<u8> {
    keys::encode([Int(TENANT), Int(1), Str(DATABASE), Str(SCHEMA), Str(name)])
}

pub fn description(id: i64) -> Vec<u8> {
    keys::encode([Int(TENANT), Int(2), Int(id)])
}

pub fn row_prefix(id: i64) -> Vec<u8> {
    keys::encode([Int(TENANT), Int(2), Int(id), Int(0)])
}

pub fn row<'a>(
    id: i64,
    primary_key: impl IntoIterator<Item = &'a Value>,
) -> Result<Vec<u8>, InvalidKey> {
    let mut key = row_prefix(id);
    for value in primary_key {
        keys::append(value.try_into()?, &mut key);
    }
    Ok(key)
}

pub fn rows(id: i64) -> KeyRange {
    keys::prefix(row_prefix(id))
}

/// Span reserved for tenant zero, including its counter, catalog, and datasets.
pub fn tenant_span() -> KeyRange {
    keys::prefix(keys::encode([Int(TENANT)]))
}

pub fn empty_map() -> Value {
    Value::Map(BTreeMap::new())
}

pub fn name_value(id: i64) -> Value {
    map([("id", Value::Int(id))])
}

pub fn dataset_id(value: &Value) -> Result<i64, InvalidDescription> {
    positive(integer(field(value, "id")?)?)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Table,
    Documents,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub field: String,
    pub ty: String,
    pub not_null: bool,
    pub dialect: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    pub id: i64,
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub dialect: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    pub kind: Kind,
    pub primary_key: Vec<String>,
    pub next_field: i64,
    pub next_index: i64,
    pub columns: Vec<Column>,
    pub indexes: Vec<Index>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("invalid dataset description")]
pub struct InvalidDescription;

impl Description {
    /// Description of a schemaless append-only ingest dataset.
    pub fn documents() -> Self {
        Self {
            kind: Kind::Documents,
            primary_key: Vec::new(),
            next_field: 1,
            next_index: 2,
            columns: Vec::new(),
            indexes: Vec::new(),
        }
    }

    pub fn encode(&self) -> Value {
        map([
            (
                "kind",
                str_value(match self.kind {
                    Kind::Table => "table",
                    Kind::Documents => "documents",
                }),
            ),
            ("primary_key", strings(&self.primary_key)),
            ("next_field", Value::Int(self.next_field)),
            ("next_index", Value::Int(self.next_index)),
            ("columns", Value::List(self.columns.iter().map(Column::encode).collect())),
            ("indexes", Value::List(self.indexes.iter().map(Index::encode).collect())),
        ])
    }

    pub fn decode(value: &Value) -> Result<Self, InvalidDescription> {
        let kind = match string(field(value, "kind")?)? {
            "table" => Kind::Table,
            "documents" => Kind::Documents,
            _ => return Err(InvalidDescription),
        };
        let primary_key = string_list(field(value, "primary_key")?)?;
        let next_field = positive(integer(field(value, "next_field")?)?)?;
        let next_index = positive(integer(field(value, "next_index")?)?)?;
        let columns = list(field(value, "columns")?)?
            .iter()
            .map(Column::decode)
            .collect::<Result<Vec<_>, _>>()?;
        let indexes = list(field(value, "indexes")?)?
            .iter()
            .map(Index::decode)
            .collect::<Result<Vec<_>, _>>()?;
        let fields: BTreeSet<_> = columns.iter().map(|column| &column.field).collect();
        let names: BTreeSet<_> = columns.iter().map(|column| &column.name).collect();
        let index_ids: BTreeSet<_> = indexes.iter().map(|index| index.id).collect();
        if fields.len() != columns.len()
            || names.len() != columns.len()
            || index_ids.len() != indexes.len()
            || indexes.iter().any(|index| index.id >= next_index)
            || primary_key.iter().collect::<BTreeSet<_>>().len() != primary_key.len()
            || (kind == Kind::Table
                && primary_key
                    .iter()
                    .chain(indexes.iter().flat_map(|index| &index.columns))
                    .any(|key| !fields.contains(key)))
        {
            return Err(InvalidDescription);
        }
        Ok(Self { kind, primary_key, next_field, next_index, columns, indexes })
    }
}

impl Column {
    fn encode(&self) -> Value {
        map([
            ("name", str_value(&self.name)),
            ("field", str_value(&self.field)),
            ("type", str_value(&self.ty)),
            ("not_null", Value::Bool(self.not_null)),
            ("dialect", Value::Map(self.dialect.clone())),
        ])
    }

    fn decode(value: &Value) -> Result<Self, InvalidDescription> {
        Ok(Self {
            name: string(field(value, "name")?)?.to_owned(),
            field: string(field(value, "field")?)?.to_owned(),
            ty: string(field(value, "type")?)?.to_owned(),
            not_null: boolean(field(value, "not_null")?)?,
            dialect: dialect(value)?,
        })
    }
}

impl Index {
    fn encode(&self) -> Value {
        map([
            ("id", Value::Int(self.id)),
            ("name", str_value(&self.name)),
            ("columns", strings(&self.columns)),
            ("unique", Value::Bool(self.unique)),
            ("dialect", Value::Map(self.dialect.clone())),
        ])
    }

    fn decode(value: &Value) -> Result<Self, InvalidDescription> {
        Ok(Self {
            id: positive(integer(field(value, "id")?)?)?,
            name: string(field(value, "name")?)?.to_owned(),
            columns: string_list(field(value, "columns")?)?,
            unique: boolean(field(value, "unique")?)?,
            dialect: dialect(value)?,
        })
    }
}

fn map<const N: usize>(values: [(&str, Value); N]) -> Value {
    Value::Map(values.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

fn str_value(value: &str) -> Value {
    Value::Str(value.to_owned())
}

fn strings(values: &[String]) -> Value {
    Value::List(values.iter().cloned().map(Value::Str).collect())
}

fn field<'a>(value: &'a Value, name: &str) -> Result<&'a Value, InvalidDescription> {
    let Value::Map(fields) = value else { return Err(InvalidDescription) };
    fields.get(name).ok_or(InvalidDescription)
}

fn dialect(value: &Value) -> Result<BTreeMap<String, Value>, InvalidDescription> {
    let Value::Map(fields) = value else { return Err(InvalidDescription) };
    match fields.get("dialect") {
        None => Ok(BTreeMap::new()),
        Some(Value::Map(dialect)) => Ok(dialect.clone()),
        Some(_) => Err(InvalidDescription),
    }
}

fn list(value: &Value) -> Result<&[Value], InvalidDescription> {
    let Value::List(values) = value else { return Err(InvalidDescription) };
    Ok(values)
}

fn string_list(value: &Value) -> Result<Vec<String>, InvalidDescription> {
    list(value)?.iter().map(|value| string(value).map(str::to_owned)).collect()
}

fn string(value: &Value) -> Result<&str, InvalidDescription> {
    let Value::Str(value) = value else { return Err(InvalidDescription) };
    Ok(value)
}

fn integer(value: &Value) -> Result<i64, InvalidDescription> {
    let Value::Int(value) = value else { return Err(InvalidDescription) };
    Ok(*value)
}

fn boolean(value: &Value) -> Result<bool, InvalidDescription> {
    let Value::Bool(value) = value else { return Err(InvalidDescription) };
    Ok(*value)
}

fn positive(n: i64) -> Result<i64, InvalidDescription> {
    if n > 0 { Ok(n) } else { Err(InvalidDescription) }
}
