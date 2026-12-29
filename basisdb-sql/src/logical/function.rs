//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar functions whose output type and null policy follow from their signature.

use super::LType;

#[derive(Debug, Clone, PartialEq)]
pub enum Function {
    Catalog(crate::catalog::pg::Builtin),
    IsFinite,
    Overlaps(LType),
    Encode,
    Concat,
    Format,
    Routine(std::sync::Arc<crate::routine::Program>),
    MakeInterval,
    IntervalHash,
    Power,
    Modulo(LType),
    Gcd(LType),
    Lcm(LType),
    IntegerBits { op: crate::bits::BitOp, ty: LType },
    FloatSend,
    QualifyInterval { field: Option<&'static str>, precision: Option<u8> },
    NullIf(LType),
    Round(LType),
    MakeDate,
    MakeTime,
    MakeTimestamp,
    DateTrunc(LType),
    DateBin(LType),
    Age,
    JustifyHours,
    JustifyDays,
    JustifyInterval,
    Sleep,
    ToChar,
    MakeTimestamptz,
    Timezone(LType),
    DateAdd { subtract: bool },
    SessionZone,
    UuidV4,
    UuidV7,
    UuidVersion,
    UuidTimestamp,
}

impl Function {
    pub(super) fn ty(&self) -> LType {
        match self {
            Self::Catalog(op) => op.ty(),
            Self::IsFinite | Self::Overlaps(_) => LType::Bool,

            Self::Power => LType::Double,
            Self::FloatSend => LType::Bytea,
            Self::IntervalHash => LType::Int4,

            Self::MakeDate => LType::Date,
            Self::MakeTime => LType::Time(6),
            Self::MakeTimestamp => LType::Timestamp,
            Self::Modulo(ty)
            | Self::Gcd(ty)
            | Self::Lcm(ty)
            | Self::IntegerBits { ty, .. }
            | Self::NullIf(ty)
            | Self::Round(ty)
            | Self::DateTrunc(ty)
            | Self::DateBin(ty)
            | Self::Timezone(ty) => *ty,
            Self::UuidTimestamp | Self::MakeTimestamptz | Self::DateAdd { .. } => {
                LType::Timestamptz
            }

            Self::Format
            | Self::Routine(_)
            | Self::SessionZone
            | Self::Sleep
            | Self::ToChar
            | Self::Encode
            | Self::Concat => LType::Text,
            Self::MakeInterval
            | Self::QualifyInterval { .. }
            | Self::Age
            | Self::JustifyHours
            | Self::JustifyDays
            | Self::JustifyInterval => LType::Interval,
            Self::UuidV4 | Self::UuidV7 => LType::Uuid,
            Self::UuidVersion => LType::Int2,
        }
    }
}
