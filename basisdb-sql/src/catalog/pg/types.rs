//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! `pg_type` and `format_type` share PostgreSQL's wire OID registry.
use super::{Bool, CATALOG, Int, LType, Null, OWNER, PUBLIC, Rows, Str, Value};
use crate::catalog::{ColumnDefault, ColumnDesc};
use crate::serve::wire::datatype;
use pgwire::api::Type;

/// The storage codes are those of PostgreSQL's type catalog. They describe
/// SQL output and default column options, not the layout of a KV record.
pub(super) struct Layout {
    pub storage: &'static str,
    pub length: i64,
    pub alignment: &'static str,
}

pub(super) fn layout(ty: &Type) -> Layout {
    let (storage, length, alignment) = match *ty {
        Type::BOOL => ("p", 1, "c"),
        Type::INT2 => ("p", 2, "s"),
        Type::INT4 | Type::OID | Type::DATE | Type::FLOAT4 => ("p", 4, "i"),
        Type::INT8 | Type::FLOAT8 | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            ("p", 8, "d")
        }
        Type::INTERVAL => ("p", 16, "d"),
        Type::TIMETZ => ("p", 12, "d"),
        Type::UUID => ("p", 16, "c"),
        Type::NUMERIC => ("m", -1, "i"),
        Type::INT8_ARRAY => ("x", -1, "d"),
        _ => ("x", -1, "i"),
    };
    Layout { storage, length, alignment }
}

pub(super) fn all() -> Rows {
    let arrays = [
        (Type::OID, Type::OID_ARRAY),
        (Type::INT2, Type::INT2_ARRAY),
        (Type::INT4, Type::INT4_ARRAY),
        (Type::INT8, Type::INT8_ARRAY),
        (Type::BOOL, Type::BOOL_ARRAY),
        (Type::TEXT, Type::TEXT_ARRAY),
    ];
    let mut rows = vec![];
    for (ty, array) in arrays {
        rows.push(scalar(&ty, 0, array.oid()));
        rows.push(scalar(&array, ty.oid(), 0));
    }
    for ty in [
        Type::BYTEA,
        Type::JSON,
        Type::VARCHAR,
        Type::FLOAT4,
        Type::FLOAT8,
        Type::DATE,
        Type::TIME,
        Type::TIMETZ,
        Type::TIMESTAMP,
        Type::TIMESTAMPTZ,
        Type::NUMERIC,
        Type::BIT,
        Type::VARBIT,
        Type::INTERVAL,
        Type::UUID,
    ] {
        rows.push(scalar(&ty, 0, 0));
    }
    rows
}

fn scalar(ty: &Type, element: u32, array: u32) -> Vec<Value> {
    let layout = layout(ty);
    vec![
        Int(i64::from(ty.oid())),
        Str(ty.name().into()),
        Int(collation(ty)),
        Int(CATALOG),
        Null,
        Int(OWNER),
        Int(element.into()),
        Int(0),
        Int(array.into()),
        Str("b".into()),
        Bool(true),
        Str(layout.storage.into()),
        Int(layout.length),
        Str(layout.alignment.into()),
    ]
}

pub(super) fn composite(name: &str, oid: i64) -> Vec<Value> {
    // OIDs are scoped to their containing catalog. The table and its
    // composite type share an identity across pg_class and pg_type.
    vec![
        Int(oid),
        Str(name.into()),
        Int(0),
        Int(PUBLIC),
        Null,
        Int(OWNER),
        Int(0),
        Int(oid),
        Int(0),
        Str("c".into()),
        Bool(true),
        Str("x".into()),
        Int(-1),
        Str("d".into()),
    ]
}

pub(super) fn collation(ty: &Type) -> i64 {
    if matches!(*ty, Type::TEXT | Type::VARCHAR | Type::TEXT_ARRAY) { 100 } else { 0 }
}

pub(super) fn pg_type(column: &ColumnDesc) -> (Type, i64) {
    let ty = column.ty;
    if let Some(length) = column.max_chars {
        return (Type::VARCHAR, i64::from(length) + 4);
    }
    let modifier = match ty {
        LType::Bit(Some(n)) | LType::VarBit(Some(n)) => i64::from(n),
        LType::Time(p) | LType::Timetz(p) if p != 6 => i64::from(p),
        LType::TimestampPrecision { digits, .. } => i64::from(digits),
        _ => -1,
    };
    (datatype(ty), modifier)
}

pub(super) fn format(oid: i64, modifier: i64) -> Option<String> {
    let ty = Type::from_oid(u32::try_from(oid).ok()?)?;
    let precision = if modifier < 0 { String::new() } else { format!("({modifier})") };
    Some(match ty {
        Type::BOOL => "boolean".into(),
        Type::INT2 => "smallint".into(),
        Type::INT4 => "integer".into(),
        Type::INT8 => "bigint".into(),
        Type::FLOAT4 => "real".into(),
        Type::FLOAT8 => "double precision".into(),
        Type::BIT => format!("bit{precision}"),
        Type::VARBIT => format!("bit varying{precision}"),
        Type::TIMETZ => format!("time{precision} with time zone"),
        Type::TIME => format!("time{precision} without time zone"),
        Type::TIMESTAMP => format!("timestamp{precision} without time zone"),
        Type::TIMESTAMPTZ => format!("timestamp{precision} with time zone"),
        Type::VARCHAR if modifier >= 4 => format!("character varying({})", modifier - 4),
        Type::VARCHAR => "character varying".into(),
        t => t.name().to_owned(),
    })
}

pub(super) fn expression(column: &ColumnDesc) -> Option<String> {
    match column.default.as_ref()? {
        ColumnDefault::Generated(source) => Some(source.clone()),
        ColumnDefault::Identity => None,
        ColumnDefault::Now => Some("now()".into()),
        ColumnDefault::Bit(b) => Some(format!("'{b}'::\"bit\"")),
        ColumnDefault::Text(s) => {
            let ty = match column.ty {
                LType::Bit(_) => "\"bit\"",
                LType::VarBit(_) => "bit varying",
                _ => "text",
            };
            Some(format!("'{}'::{ty}", s.replace('\'', "''")))
        }
    }
}
