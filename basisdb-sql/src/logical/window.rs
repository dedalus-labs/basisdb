//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Slot-typed order expressions used by windows and ordered aggregates.

use super::{LExpr, LType};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq)]
pub struct OrderTerm {
    pub expr: LExpr,
    pub desc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Window {
    pub partition: Vec<LExpr>,
    pub order: Vec<OrderTerm>,
    pub function: WindowFunction,
}

#[derive(Debug, Clone, PartialEq)]
pub enum WindowFunction {
    RowNumber,
    /// Signed offset from the current row. LAG moves backward, LEAD forward.
    Offset {
        value: Box<LExpr>,
        distance: i64,
        default: Option<Box<LExpr>>,
    },
}

impl WindowFunction {
    pub(crate) fn ty(&self) -> LType {
        match self {
            Self::RowNumber => LType::Int,
            Self::Offset { value, .. } => value.ty(),
        }
    }
}

/// Element types for transient one-dimensional SQL arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Element {
    Oid,
    Int2,
    Int4,
    Int8,
    Bool,
    Text,
}

impl Element {
    pub(crate) fn scalar(self) -> LType {
        match self {
            Self::Oid => LType::Oid,
            Self::Int2 => LType::Int2,
            Self::Int4 => LType::Int4,
            Self::Int8 => LType::Int,
            Self::Bool => LType::Bool,
            Self::Text => LType::Text,
        }
    }
}
