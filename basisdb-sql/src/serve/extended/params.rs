//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bind parameters arrive separately from syntax. Decode them only under
//! the parameter types declared by Parse or inferred from the catalog.

use pgwire::api::Type;
use pgwire::api::portal::Portal;
use pgwire::error::PgWireResult;
use pgwire::messages::extendedquery::Bind;

use super::{Prepared, invalid};
use crate::logical::{LType, Literal};

pub(super) fn logical(ty: Option<&Type>) -> PgWireResult<Option<LType>> {
    Ok(Some(match ty.cloned() {
        None | Some(Type::UNKNOWN) => return Ok(None),
        Some(Type::INT2) => LType::Int2,
        Some(Type::INT4) => LType::Int4,
        Some(Type::OID) => LType::Oid,
        Some(Type::INT8) => LType::Int,
        Some(Type::FLOAT4) => LType::Real,
        Some(Type::FLOAT8) => LType::Double,
        Some(Type::BOOL) => LType::Bool,
        Some(Type::TEXT | Type::VARCHAR) => LType::Text,
        Some(Type::BYTEA) => LType::Bytea,
        Some(Type::UUID) => LType::Uuid,
        Some(Type::DATE) => LType::Date,
        Some(Type::TIME) => LType::Time(6),
        Some(Type::TIMETZ) => LType::Timetz(6),
        _ => return Err(invalid("0A000", "unsupported prepared parameter type")),
    }))
}

/// A protocol format vector is empty, uniform, or one code per field.
/// Validate before pgwire indexes per-column format codes.
pub(super) fn validate(bind: &Bind, prepared: Option<&Prepared>) -> PgWireResult<()> {
    let count = prepared.map_or(0, |p| p.parameters.len());
    if count != bind.parameters.len() {
        return Err(invalid("08P01", "bind parameter count does not match prepared statement"));
    }
    let result_count = prepared.map_or(0, |p| p.columns.len());
    for (codes, n) in
        [(&bind.parameter_format_codes, count), (&bind.result_column_format_codes, result_count)]
    {
        if codes.len() > 1 && codes.len() != n {
            return Err(invalid("08P01", "wrong number of format codes"));
        }
        if codes.iter().any(|code| !matches!(code, 0 | 1)) {
            return Err(invalid("08P01", "invalid format code"));
        }
    }
    Ok(())
}

pub(super) fn decode(portal: &Portal<Prepared>) -> PgWireResult<Vec<(LType, Literal)>> {
    let types = &portal.statement.statement.parameters;
    types
        .iter()
        .zip(&portal.parameters)
        .enumerate()
        .map(|(i, (&ty, param))| {
            let value = match param {
                None => Literal::Null,
                Some(bytes) if portal.parameter_format.is_binary(i) => binary(bytes, ty)?,
                Some(_) if ty == LType::Bytea => portal
                    .parameter::<Vec<u8>>(i, &Type::BYTEA)
                    .map_err(|_| invalid("22P02", "invalid bytea parameter"))?
                    .map_or(Literal::Null, Literal::Bytes),
                Some(bytes) => text(bytes, ty)?,
            };
            Ok((ty, value))
        })
        .collect()
}

fn text(bytes: &[u8], ty: LType) -> PgWireResult<Literal> {
    let value =
        std::str::from_utf8(bytes).map_err(|_| invalid("22021", "invalid UTF-8 in parameter"))?;
    if value.contains('\0') {
        return Err(invalid("22021", "null byte in text parameter"));
    }
    crate::input::parse(value, ty).map_err(|e| invalid(e.sqlstate(), &e.to_string()))
}

fn binary(bytes: &[u8], ty: LType) -> PgWireResult<Literal> {
    let malformed = || invalid("22P03", "invalid binary parameter");
    Ok(match ty {
        LType::Real => Literal::Float(crate::float::ordered(f64::from(f32::from_be_bytes(
            bytes.try_into().map_err(|_| malformed())?,
        )))),
        LType::Double => Literal::Float(crate::float::ordered(f64::from_be_bytes(
            bytes.try_into().map_err(|_| malformed())?,
        ))),
        LType::Int2 => {
            Literal::Int(i16::from_be_bytes(bytes.try_into().map_err(|_| malformed())?).into())
        }
        LType::Oid => {
            Literal::Int(u32::from_be_bytes(bytes.try_into().map_err(|_| malformed())?).into())
        }
        LType::Int4 | LType::Date => {
            Literal::Int(i32::from_be_bytes(bytes.try_into().map_err(|_| malformed())?).into())
        }
        LType::Int => Literal::Int(i64::from_be_bytes(bytes.try_into().map_err(|_| malformed())?)),
        LType::Timetz(precision) => {
            let time =
                crate::temporal::ZonedTime::from_wire(bytes, precision).map_err(|_| malformed())?;
            Literal::Bytes(time.encode())
        }
        LType::Time(precision) => {
            let micros = i64::from_be_bytes(bytes.try_into().map_err(|_| malformed())?);
            let rounded =
                crate::temporal::round_time(micros, precision).map_err(|_| malformed())?;
            Literal::Int(rounded)
        }
        LType::Text => text(bytes, ty)?,
        LType::Bytea => Literal::Bytes(bytes.to_vec()),
        LType::Bool => {
            let [value] = bytes else { return Err(malformed()) };
            Literal::Bool(*value != 0)
        }
        LType::Uuid => {
            Literal::Text(uuid::Uuid::from_slice(bytes).map_err(|_| malformed())?.to_string())
        }
        _ => return Err(invalid("0A000", "unsupported binary parameter type")),
    })
}
