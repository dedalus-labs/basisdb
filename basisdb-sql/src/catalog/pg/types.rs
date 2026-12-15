//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! `pg_type` and `format_type` share PostgreSQL's wire OID registry.
use super::{CATALOG, Int, LType, Rows, Str};
use crate::catalog::{ColumnDefault, ColumnDesc};
use crate::serve::wire::datatype;
use pgwire::api::Type;

pub(super) fn all() -> Rows {
    [
        Type::BOOL,
        Type::BYTEA,
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::OID,
        Type::JSON,
        Type::TEXT,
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
    ]
    .iter()
    .map(|ty| {
        vec![Int(i64::from(ty.oid())), Str(ty.name().into()), Int(collation(ty)), Int(CATALOG)]
    })
    .collect()
}

pub(super) fn collation(ty: &Type) -> i64 {
    if matches!(*ty, Type::TEXT | Type::VARCHAR) { 100 } else { 0 }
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
