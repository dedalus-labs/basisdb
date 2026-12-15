//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Catalog scalars operate on typed rows and the same statement view.
use super::{
    Bool, Int, LType, Null, RowError, Rows, Str, Value,
    objects::{identifier, object_id},
    types,
};

#[derive(Debug, Clone, PartialEq)]
pub enum Builtin {
    Visible,
    Ancestors,
    Root,
    Publishable,
    Statistics,
    Series(LType),
    AnyEq,
    Upper,
    At,
    IntArray,
    JoinArray(Box<crate::logical::Logical>),
    FormatType,
    GetExpr,
    GetView,
    GetIndex,
    GetConstraint,
    User,
    Relation,
    Namespace,
    Type,
    Regex,
}

impl Builtin {
    pub(crate) fn ty(&self) -> LType {
        match self {
            Self::Visible | Self::Regex | Self::AnyEq | Self::Publishable => LType::Bool,
            Self::Series(ty) => *ty,
            Self::Ancestors | Self::Root | Self::Relation => LType::Oid,
            Self::At | Self::Upper => LType::Int4,
            _ => LType::Text,
        }
    }

    pub(crate) fn returns_set(&self) -> bool {
        matches!(self, Self::Series(_) | Self::Ancestors)
    }

    pub(crate) fn rows(
        &self,
        values: &[Value],
        limit: Option<usize>,
        mut read: impl FnMut(&str) -> Result<Rows, RowError>,
    ) -> Result<Rows, RowError> {
        if values.contains(&Null) {
            return Ok(Vec::new());
        }
        match (self, values) {
            (Self::Series(ty), args) => {
                let values = series(*ty, args, limit)?;
                Ok(values.into_iter().map(|n| vec![Int(n)]).collect())
            }
            (Self::Ancestors, [v]) => {
                Ok(ancestors(relation(v, &read("pg_class")?)?, &read("pg_inherits")?)?
                    .into_iter()
                    .map(|v| vec![v])
                    .collect())
            }
            _ => Err(RowError::Unsupported("set function arguments".into())),
        }
    }

    fn collection(&self, values: &[Value]) -> Result<Value, RowError> {
        Ok(match (self, values) {
            (Self::AnyEq, [value, Value::List(elements)]) => {
                if elements.contains(value) {
                    Bool(true)
                } else if elements.contains(&Null) {
                    Null
                } else {
                    Bool(false)
                }
            }
            (Self::Upper, [Value::List(items), Int(1)]) if items.is_empty() => Null,
            (Self::Upper, [Value::List(items), Int(1)]) => {
                Int(i64::try_from(items.len()).map_err(|_| RowError::Overflow("array".into()))?)
            }
            (Self::At, [Value::List(items), Int(index)]) => usize::try_from(*index)
                .ok()
                .and_then(|i| i.checked_sub(1))
                .and_then(|i| items.get(i))
                .cloned()
                .unwrap_or(Null),
            (Self::IntArray, [v @ Value::List(_)]) => v.clone(),
            _ => return Err(RowError::Unsupported("array arguments".into())),
        })
    }

    pub(crate) fn eval(
        &self,
        values: &[Value],
        mut read: impl FnMut(&str) -> Result<Rows, RowError>,
    ) -> Result<Value, RowError> {
        if values.contains(&Null) && !matches!(self, Self::FormatType) {
            return Ok(Null);
        }
        let answer = match (self, values) {
            (Self::Visible, [id]) => Bool(read("pg_class")?.iter().any(|row| row[0] == *id)),
            (Self::GetExpr, [Str(text), ..]) => Str(text.clone()),
            (Self::GetView, [id] | [id, Bool(_)]) => {
                let oid = relation(id, &read("pg_class")?)?;
                read("pg_views")?
                    .into_iter()
                    .find(|r| matches!(&r[1], Str(name) if Int(object_id(name)) == oid))
                    .map_or(Null, |row| row[3].clone())
            }
            (Self::FormatType, [Int(oid), Int(modifier)]) => {
                types::format(*oid, *modifier).map_or(Null, Str)
            }
            (Self::FormatType | Self::Type, [Int(oid)] | [Int(oid), Null]) => {
                types::format(*oid, -1).map_or(Null, Str)
            }
            (Self::Relation, [id]) => relation(id, &read("pg_class")?)?,
            (Self::Root, [id]) => {
                ancestors(relation(id, &read("pg_class")?)?, &read("pg_inherits")?)?
                    .pop()
                    .unwrap_or(Null)
            }
            (Self::Publishable, [id]) => {
                let classes = read("pg_class")?;
                let oid = relation(id, &classes)?;
                classes.iter().find(|r| r[0] == oid).map_or(Null, |r| Bool(r[3] == Str("r".into())))
            }
            (Self::Statistics, [id]) => {
                if read("pg_statistic_ext")?.iter().any(|r| r[0] == *id) {
                    return Err(RowError::Unsupported("extended statistics".into()));
                }
                Null
            }
            (Self::AnyEq | Self::Upper | Self::At | Self::IntArray, _) => {
                self.collection(values)?
            }
            (Self::Namespace, [id]) => read("pg_namespace")?
                .into_iter()
                .find(|r| r[0] == *id)
                .map_or(Null, |r| r[1].clone()),
            (Self::GetConstraint, [Int(id), ..]) => {
                constraint(*id, read("information_schema.key_column_usage")?)
            }
            (Self::GetIndex, [Int(id), options @ ..]) => {
                let index = read("pg_indexes")?
                    .into_iter()
                    .find(|r| matches!(&r[2],Str(n) if object_id(n)==*id));
                let Some(index) = index else { return Ok(Null) };
                match options {
                    [] | [Int(0), Bool(_)] => index[4].clone(),
                    [number @ Int(_), Bool(_)] => index_column(*id, number, read("pg_attribute")?),
                    _ => return Err(RowError::Unsupported("index definition options".into())),
                }
            }
            (Self::Regex, [Str(value), Str(pattern)]) => {
                let re = regex_lite::Regex::new(pattern)
                    .map_err(|_| RowError::Unsupported("invalid regular expression".into()))?;
                Bool(re.is_match(value))
            }
            _ => {
                return Err(RowError::Unsupported(format!(
                    "catalog function {self:?} for these arguments"
                )));
            }
        };
        Ok(answer)
    }
}

fn relation(id: &Value, classes: &[Vec<Value>]) -> Result<Value, RowError> {
    match id {
        Int(_) => Ok(id.clone()),
        Str(text) => {
            if let Ok(oid) = text.parse::<u32>() {
                return Ok(Int(oid.into()));
            }
            let (namespace, name) = match text.split_once('.') {
                Some(("public", name)) => (Some(super::PUBLIC), name),
                Some(("pg_catalog", name)) => (Some(super::CATALOG), name),
                _ => (None, text.as_str()),
            };
            classes
                .iter()
                .find(|r| {
                    namespace.is_none_or(|id| r[1] == Int(id)) && matches!(&r[2],Str(n) if n==name)
                })
                .map(|r| r[0].clone())
                .ok_or_else(|| RowError::UndefinedTable(text.clone()))
        }
        _ => Err(RowError::Unsupported("invalid relation identifier".into())),
    }
}

fn ancestors(mut id: Value, inheritance: &[Vec<Value>]) -> Result<Vec<Value>, RowError> {
    let mut path = vec![];
    while let Some(parent) = inheritance.iter().find(|r| r[0] == id) {
        if path.contains(&id) {
            return Err(RowError::Corrupt("inheritance cycle".into()));
        }
        path.push(id);
        id = parent[1].clone();
    }
    if !path.is_empty() {
        path.push(id);
    }
    Ok(path)
}

fn series(ty: LType, args: &[Value], limit: Option<usize>) -> Result<Vec<i64>, RowError> {
    let [Int(start), Int(stop), rest @ ..] = args else {
        return Err(RowError::Unsupported("series bounds".into()));
    };
    let values = match rest {
        [] => crate::temporal::integer_series(*start, *stop, 1, limit)?,
        [Int(step)] => crate::temporal::integer_series(*start, *stop, *step, limit)?,
        [Value::Bytes(bytes), zone @ ..] => {
            let interval = crate::interval::Interval::decode(bytes)?;
            let settings = crate::settings::current();
            let zone = match (ty, zone) {
                (LType::Timestamptz, [Str(zone)]) => Some(zone.as_str()),
                (LType::Timestamptz, []) => Some(settings.zone.as_str()),
                (LType::Timestamp, []) => None,
                _ => return Err(RowError::Unsupported("series time zone".into())),
            };
            crate::temporal::generate_series(*start, *stop, interval, zone, limit)?
        }
        _ => return Err(RowError::Unsupported("series step".into())),
    };
    Ok(values)
}

fn index_column(id: i64, number: &Value, attributes: Rows) -> Value {
    for row in attributes {
        if let [Int(oid), Str(name), _, _, position, ..] = row.as_slice()
            && *oid == id
            && position == number
        {
            return Str(identifier(name));
        }
    }
    Str(String::new())
}

fn constraint(id: i64, usages: Rows) -> Value {
    let mut columns = vec![];
    for row in usages {
        if let [Str(name), _, _, Str(column), ..] = row.as_slice()
            && object_id(name) == id
        {
            columns.push(identifier(column));
        }
    }
    if columns.is_empty() { Null } else { Str(format!("PRIMARY KEY ({})", columns.join(", "))) }
}
