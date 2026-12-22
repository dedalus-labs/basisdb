//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Result metadata and value encoding share the client-selected formats.

use std::sync::Arc;

use basisdb_mvcc::Value;
use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::results::{
    CopyEncoder, CopyResponse, CopyTextOptions, DataRowEncoder, FieldFormat, FieldInfo,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::types::ToSqlText;
use postgres_types::ToSql;

use super::ServeError;
use crate::logical::{Element, LType};
use crate::rows::RowError;

pub(crate) fn datatype(ty: LType) -> Type {
    match ty {
        LType::Json => Type::JSON,
        LType::Array(element) => match element {
            Element::Oid => Type::OID_ARRAY,
            Element::Int2 => Type::INT2_ARRAY,
            Element::Int4 => Type::INT4_ARRAY,
            Element::Int8 => Type::INT8_ARRAY,
            Element::Bool => Type::BOOL_ARRAY,
            Element::Text => Type::TEXT_ARRAY,
        },
        LType::Text | LType::Unknown => Type::TEXT,
        LType::Int => Type::INT8,
        LType::Int2 => Type::INT2,
        LType::Int4 => Type::INT4,
        LType::TimestampPrecision { zoned: true, .. } | LType::Timestamptz => Type::TIMESTAMPTZ,
        LType::TimestampPrecision { zoned: false, .. } | LType::Timestamp => Type::TIMESTAMP,
        LType::Bytea => Type::BYTEA,
        LType::Numeric => Type::NUMERIC,
        LType::Bool => Type::BOOL,
        LType::Interval => Type::INTERVAL,
        LType::Time(_) => Type::TIME,
        LType::Timetz(_) => Type::TIMETZ,
        LType::Date => Type::DATE,
        LType::Uuid => Type::UUID,
        LType::Bit(_) => Type::BIT,
        LType::VarBit(_) => Type::VARBIT,
        LType::Real => Type::FLOAT4,
        LType::Oid => Type::OID,
        LType::Double => Type::FLOAT8,
    }
}

pub(super) fn invalid(code: &str, message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), code.into(), message.into())))
}

pub(super) fn fields(columns: &[(String, LType)], format: &Format) -> PgWireResult<Vec<FieldInfo>> {
    if let Format::Individual(codes) = format
        && codes.len() != columns.len()
    {
        return Err(invalid("08P01", "wrong number of result formats"));
    }
    columns
        .iter()
        .enumerate()
        .map(|(i, (name, ty))| {
            let fmt = format.format_for(i);
            if fmt == FieldFormat::Binary
                && matches!(ty, LType::Numeric | LType::Interval | LType::Bit(_) | LType::VarBit(_))
            {
                return Err(invalid("0A000", "binary output for this type is not supported"));
            }
            Ok(FieldInfo::new(name.clone(), None, None, datatype(*ty), fmt))
        })
        .collect()
}

pub(super) fn encode(
    fields: &Arc<Vec<FieldInfo>>,
    rows: &[Vec<Value>],
) -> Result<Vec<DataRow>, ServeError> {
    let mut encoder = DataRowEncoder::new(Arc::clone(fields));
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        encode_row(&mut encoder, fields, row)?;
        out.push(encoder.take_row());
    }
    Ok(out)
}

/// COPY uses the same session formatting as SELECT. The wire encoder owns
/// delimiters, escaping, SQL nulls and the terminating newline.
pub(super) fn copy(
    columns: &[(String, LType)],
    rows: Vec<Vec<Value>>,
) -> Result<CopyResponse, ServeError> {
    let fields = Arc::new(fields(columns, &Format::UnifiedText)?);
    let mut encoder = CopyEncoder::new_text(fields.clone(), CopyTextOptions::default());
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        encode_row(&mut encoder, &fields, &row)?;
        out.push(Ok(encoder.take_copy()));
    }
    Ok(CopyResponse::new(0, columns.len(), futures::stream::iter(out)))
}

trait Encoder {
    fn encode_field<T: ToSql + ToSqlText>(&mut self, value: &T) -> PgWireResult<()>;
}

impl Encoder for DataRowEncoder {
    fn encode_field<T: ToSql + ToSqlText>(&mut self, value: &T) -> PgWireResult<()> {
        Self::encode_field(self, value)
    }
}

impl Encoder for CopyEncoder {
    fn encode_field<T: ToSql + ToSqlText>(&mut self, value: &T) -> PgWireResult<()> {
        Self::encode_field(self, value)
    }
}

fn encode_row(
    encoder: &mut impl Encoder,
    fields: &[FieldInfo],
    row: &[Value],
) -> Result<(), ServeError> {
    if row.len() != fields.len() {
        return Err(RowError::Corrupt("row width differs from description".into()).into());
    }
    for (value, field) in row.iter().zip(fields) {
        encode_value(encoder, value, field)?;
    }
    Ok(())
}

fn encode_value(
    encoder: &mut impl Encoder,
    value: &Value,
    field: &FieldInfo,
) -> Result<(), ServeError> {
    let ty = field.datatype();
    let binary = field.format() == FieldFormat::Binary;
    match value {
        Value::Null => encoder.encode_field(&None::<i64>)?,
        Value::List(values) => encode_array(encoder, values, ty)?,
        // A JSON boolean extracted as text retains its full spelling.
        Value::Bool(b) if *ty == Type::TEXT => encoder.encode_field(&b.to_string())?,
        Value::Bool(b) => encoder.encode_field(b)?,
        Value::Bytes(data) if !binary && *ty == Type::INTERVAL => {
            let interval = crate::interval::Interval::decode(data).map_err(RowError::from)?;
            encoder.encode_field(&interval.format(crate::settings::current().intervals))?;
        }
        Value::Bytes(data) if *ty == Type::TIMETZ => {
            let time = crate::temporal::ZonedTime::decode(data)
                .map_err(crate::SqlError::from)
                .map_err(RowError::Input)?;
            if binary {
                encoder.encode_field(&time.to_wire())?;
            } else {
                encoder.encode_field(&time.to_string())?;
            }
        }
        Value::Bytes(data) if binary => encoder.encode_field(data)?,
        Value::Bytes(data) => encoder.encode_field(&format!("\\x{}", hex::encode(data)))?,
        Value::Int(n) if binary => encode_integer(encoder, *n, ty)?,
        Value::Int(n) if matches!(*ty, Type::TIMESTAMP | Type::TIMESTAMPTZ) => {
            let session = crate::settings::current();
            let zone = (*ty == Type::TIMESTAMPTZ).then_some(session.zone.as_str());
            let text =
                crate::temporal::format_timestamp_with(*n, session.style, session.order, zone)
                    .map_err(crate::SqlError::from)
                    .map_err(RowError::Input)?;
            encoder.encode_field(&text)?;
        }
        Value::Int(n) if *ty == Type::TIME => {
            encoder.encode_field(&crate::temporal::format_time(*n))?;
        }
        Value::Int(n) if *ty == Type::DATE => {
            let session = crate::settings::current();
            encoder.encode_field(&crate::temporal::format_date_with(
                *n,
                session.style,
                session.order,
            ))?;
        }
        Value::Int(n) => encoder.encode_field(n)?,
        Value::Float(x) if !binary => {
            let width = if *ty == Type::FLOAT4 { LType::Real } else { LType::Double };
            encoder.encode_field(&crate::float::text(x.get(), width).map_err(RowError::Input)?)?;
        }
        Value::Float(x) if *ty == Type::FLOAT4 => {
            encoder.encode_field(&crate::float::real(x.get()).map_err(RowError::Input)?)?;
        }
        Value::Float(x) => encoder.encode_field(&x.get())?,
        Value::Str(s) if binary && *ty == Type::UUID => {
            let uuid = uuid::Uuid::parse_str(s).map_err(|_| RowError::Corrupt("UUID".into()))?;
            encoder.encode_field(&uuid.as_bytes().as_slice())?;
        }
        Value::Str(s) => encoder.encode_field(s)?,
        other @ Value::Map(_) => {
            return Err(RowError::Unsupported(format!("sending {other:?} as a SQL value")).into());
        }
    }
    Ok(())
}

fn encode_integer(encoder: &mut impl Encoder, n: i64, ty: &Type) -> Result<(), ServeError> {
    let overflow = || RowError::Overflow(ty.name().to_owned());
    match *ty {
        Type::OID => encoder.encode_field(&u32::try_from(n).map_err(|_| overflow())?)?,
        Type::INT2 => encoder.encode_field(&i16::try_from(n).map_err(|_| overflow())?)?,
        Type::INT4 | Type::DATE => {
            encoder.encode_field(&i32::try_from(n).map_err(|_| overflow())?)?;
        }
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            // PostgreSQL timestamps count microseconds from 2000-01-01.
            let micros = crate::temporal::timestamp_to_wire(n).map_err(|_| overflow())?;
            encoder.encode_field(&micros)?;
        }
        _ => encoder.encode_field(&n)?,
    }
    Ok(())
}

fn encode_array(encoder: &mut impl Encoder, values: &[Value], ty: &Type) -> Result<(), ServeError> {
    fn elements<T>(
        values: &[Value],
        decode: impl Fn(&Value) -> Option<T>,
    ) -> Result<Vec<Option<T>>, RowError> {
        values
            .iter()
            .map(|v| match v {
                Value::Null => Ok(None),
                v => decode(v)
                    .map(Some)
                    .ok_or_else(|| RowError::Corrupt("array element type".into())),
            })
            .collect()
    }
    let int = |value: &Value| match value {
        Value::Int(n) => Some(*n),
        _ => None,
    };
    match *ty {
        Type::OID_ARRAY => {
            encoder.encode_field(&elements(values, |v| u32::try_from(int(v)?).ok())?)?;
        }
        Type::INT2_ARRAY => {
            encoder.encode_field(&elements(values, |v| i16::try_from(int(v)?).ok())?)?;
        }
        Type::INT4_ARRAY => {
            encoder.encode_field(&elements(values, |v| i32::try_from(int(v)?).ok())?)?;
        }
        Type::INT8_ARRAY => encoder.encode_field(&elements(values, int)?)?,
        Type::BOOL_ARRAY => encoder.encode_field(&elements(values, |v| match v {
            Value::Bool(b) => Some(*b),
            _ => None,
        })?)?,
        Type::TEXT_ARRAY => encoder.encode_field(&elements(values, |v| match v {
            Value::Str(s) => Some(s.clone()),
            _ => None,
        })?)?,
        _ => return Err(RowError::Unsupported(format!("array of {}", ty.name())).into()),
    }
    Ok(())
}
