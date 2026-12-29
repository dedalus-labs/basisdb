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
    Database,
    Encoding,
    SharedDescription,
    Procedure,
    GetConfig,
    SetConfig,
    Schemas,
    InRecovery,
    Visible,
    Ancestors,
    Root,
    Publishable,
    Statistics,
    Series(LType),
    AnyEq,
    Options,
    Unnest(crate::logical::Element),
    Array(crate::logical::Element),
    Remove(crate::logical::Element),
    NameByte,
    Distinct { negated: bool },
    QuoteIdent,
    QuoteLiteral,
    Substr,
    Trigger,
    AclDefault,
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
    NamespaceOid,
    Type,
    Regex,
}

impl Builtin {
    pub(crate) fn ty(&self) -> LType {
        match self {
            Self::Distinct { .. }
            | Self::InRecovery
            | Self::Visible
            | Self::Regex
            | Self::AnyEq
            | Self::Publishable => LType::Bool,
            Self::AclDefault | Self::Schemas => LType::Array(crate::logical::Element::Text),
            Self::Unnest(e) => e.scalar(),
            Self::Array(e) | Self::Remove(e) => LType::Array(*e),
            Self::Series(ty) => *ty,
            Self::NamespaceOid | Self::Ancestors | Self::Root | Self::Relation => LType::Oid,
            Self::At | Self::Upper => LType::Int4,
            _ => LType::Text,
        }
    }

    pub(crate) fn returns_set(&self) -> bool {
        matches!(self, Self::Series(_) | Self::Ancestors | Self::Unnest(_))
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
            (Self::Unnest(_), [Value::List(values)]) => Ok(values
                .iter()
                .take(limit.unwrap_or(values.len()))
                .map(|v| vec![v.clone()])
                .collect()),
            (Self::Options, [Value::List(values)]) => values
                .iter()
                .take(limit.unwrap_or(values.len()))
                .map(|item| {
                    let Str(text) = item else {
                        return Err(RowError::Unsupported("non-text option".into()));
                    };
                    let (k, v) = text
                        .split_once('=')
                        .map_or((text.as_str(), Null), |(k, v)| (k, Str(v.into())));
                    Ok(vec![Str(k.into()), v])
                })
                .collect(),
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
        match (self, values) {
            (Self::Array(_), values) => return Ok(Value::List(values.to_vec())),
            (Self::Remove(_), [Value::List(v), key]) => {
                return Ok(Value::List(v.iter().filter(|x| *x != key).cloned().collect()));
            }

            _ => {}
        }
        if let (Self::SetConfig, [Str(name), value, Bool(local)]) = (self, values) {
            let setting = match value {
                Str(s) => Some(s.as_str()),
                Null => None,
                _ => return Err(RowError::Unsupported("non-text setting".into())),
            };
            return crate::settings::set(name, setting, *local);
        }
        if values.contains(&Null) && !matches!(self, Self::FormatType) {
            return Ok(Null);
        }
        let answer = match (self, values) {
            (Self::Encoding, [Int(6)]) => Str("UTF8".into()),
            // There is no COMMENT ON for shared objects yet.
            (Self::SharedDescription, [Int(_), Str(_)]) => Null,
            (Self::Database, []) => Str(crate::settings::current().database),
            (Self::QuoteIdent, [Str(s)]) => Str(identifier(s)),
            (Self::QuoteLiteral, [Str(s)]) => Str(crate::routine::quote(s)),
            (Self::Substr, [Str(s), Int(pos), rest @ ..]) => substring(s, *pos, rest)?,
            (Self::NameByte, [Str(s), Int(index)]) => usize::try_from(*index)
                .ok()
                .and_then(|i| s.as_bytes().get(i))
                .map_or(Null, |&b| Str(char::from(b).to_string())),
            (Self::Trigger, [id, ..]) => {
                if read("pg_trigger")?.iter().any(|row| row.first() == Some(id)) {
                    return Err(RowError::Unsupported("trigger definition".into()));
                }
                Null
            }
            (Self::AclDefault, [Str(kind), Int(id)]) => acl(kind, *id, &read("pg_roles")?)?,
            (Self::Procedure, [Int(id)]) => match *id {
                0 => Str("-".into()),
                3 => Str("heap_tableam_handler".into()),
                330 => Str("bthandler".into()),
                331 => Str("hashhandler".into()),
                _ => read("pg_proc")?
                    .into_iter()
                    .find(|row| row[0] == Int(*id))
                    .map_or_else(|| Str(id.to_string()), |row| row[1].clone()),
            },
            (Self::GetConfig, [Str(key)]) => crate::settings::get(key, false)?,
            (Self::GetConfig, [Str(key), Bool(missing)]) => crate::settings::get(key, *missing)?,
            (Self::InRecovery, []) => Bool(crate::settings::in_recovery()),
            (Self::Schemas, [Bool(implicit)]) => {
                crate::settings::current().search_path.schemas(*implicit)
            }
            (Self::Visible, [id]) => {
                let public = crate::settings::current().search_path.public();
                Bool(
                    read("pg_class")?
                        .iter()
                        .any(|row| row[0] == *id && (public || row[1] == Int(super::CATALOG))),
                )
            }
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
            (Self::User, [id]) => {
                read("pg_roles")?.into_iter().find(|r| r[0] == *id).map_or(Null, |r| r[1].clone())
            }
            (Self::NamespaceOid, [name]) => read("pg_namespace")?
                .into_iter()
                .find(|r| r[1] == *name)
                .map(|r| r[0].clone())
                .ok_or_else(|| RowError::Unsupported("unknown namespace".into()))?,
            (Self::Namespace, [id]) => read("pg_namespace")?
                .into_iter()
                .find(|r| r[0] == *id)
                .map_or(Null, |r| r[1].clone()),
            (Self::GetConstraint, [Int(id), ..]) => constraint(
                *id,
                read("pg_constraint")?,
                read("information_schema.key_column_usage")?,
            ),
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

fn constraint(id: i64, definitions: Rows, usages: Rows) -> Value {
    let Some(row) = definitions.into_iter().find(|row| row[0] == Int(id)) else {
        return Null;
    };
    let kind = match &row[3] {
        Str(code) if code == "p" => "PRIMARY KEY",
        Str(code) if code == "u" => "UNIQUE",
        _ => return Null,
    };
    let mut columns = vec![];
    for row in usages {
        if let [Str(name), _, _, Str(column), ..] = row.as_slice()
            && object_id(name) == id
        {
            columns.push(identifier(column));
        }
    }
    if columns.is_empty() { Null } else { Str(format!("{kind} ({})", columns.join(", "))) }
}

/// PostgreSQL 16 defaults for owner and PUBLIC privileges. An ACL element
/// has the form grantee=privileges/grantor. An empty grantee means PUBLIC.
fn acl(kind: &str, owner: i64, roles: &Rows) -> Result<Value, RowError> {
    let role = roles
        .iter()
        .find(|r| r[0] == Int(owner))
        .and_then(|r| match &r[1] {
            Str(s) => Some(identifier(s)),
            _ => None,
        })
        .unwrap_or_else(|| owner.to_string());
    let (public, private) = match kind {
        "r" => ("", "arwdDxt"),
        "n" => ("", "UC"),
        "f" => ("X", "X"),
        "s" => ("", "rwU"),
        "S" | "F" => ("", "U"),
        "T" | "l" => ("U", "U"),
        "d" => ("Tc", "CTc"),
        "t" => ("", "C"),
        "c" => ("", ""),
        _ => return Err(RowError::Unsupported(format!("ACL kind {kind}"))),
    };
    let mut entries = Vec::new();
    if !public.is_empty() {
        entries.push(Str(format!("={public}/{role}")));
    }
    if !private.is_empty() {
        entries.push(Str(format!("{role}={private}/{role}")));
    }
    Ok(Value::List(entries))
}

fn substring(text: &str, start: i64, rest: &[Value]) -> Result<Value, RowError> {
    let offset = usize::try_from(start.saturating_sub(1)).unwrap_or(0);
    let length = match rest {
        [] => usize::MAX,
        [Int(n)] if *n >= 0 => {
            usize::try_from(n.saturating_add(start.saturating_sub(1).min(0))).unwrap_or(0)
        }
        [Int(_)] => return Err(crate::bits::BitError::NegativeLength.into()),
        _ => return Err(RowError::Unsupported("substring length".into())),
    };
    Ok(Str(text.chars().skip(offset).take(length).collect()))
}
