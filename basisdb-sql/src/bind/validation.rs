//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! The non-throwing input API uses exactly the same parser as a cast.
use sqlparser::ast::{FunctionArg, FunctionArgExpr};

use crate::error::{SqlError, unsupported};
use crate::input;
use crate::logical::{LExpr, LType, Literal, Logical};

pub(super) fn error_info(args: &[FunctionArg]) -> Result<Logical, SqlError> {
    let [
        FunctionArg::Unnamed(FunctionArgExpr::Expr(value)),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(target)),
    ] = args
    else {
        return Err(unsupported("pg_input_error_info arguments"));
    };
    let target = input::named(input::string(target)?)?;
    let error = target.validate(input::string(value)?).err();
    let hint = match &error {
        Some(SqlError::Temporal(e)) => e.hint().map(ToOwned::to_owned),
        _ => None,
    };
    let fields = [
        ("message", error.as_ref().map(ToString::to_string)),
        ("detail", None),
        ("hint", hint),
        ("sql_error_code", error.map(|e| e.sqlstate().to_owned())),
    ];
    let columns = fields
        .iter()
        .enumerate()
        .map(|(index, (name, _))| ((*name).into(), LExpr::Column { index, ty: LType::Text }))
        .collect();
    let row = fields
        .into_iter()
        .map(|(_, value)| LExpr::Typed {
            value: value.map_or(Literal::Null, Literal::Text),
            ty: LType::Text,
        })
        .collect();
    Ok(Logical::Values { rows: vec![row], columns })
}
