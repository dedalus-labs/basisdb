//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bind the supported timestamp and interval literals.

use sqlparser::ast::{DataType, Expr, Interval, TimezoneInfo, TypedString, Value};

use crate::error::{SqlError, unsupported};
use crate::logical::LExpr;

pub(super) fn bind_epoch(typed: &TypedString) -> Result<LExpr, SqlError> {
    let TypedString { data_type, value, uses_odbc_syntax } = typed;
    let timestamptz = matches!(
        data_type,
        DataType::Timestamp(None, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz)
    );
    match &value.value {
        Value::SingleQuotedString(s) if timestamptz && !uses_odbc_syntax && s == "epoch" => {
            Ok(LExpr::Epoch)
        }
        _ => Err(unsupported(format!("the literal {typed}"))),
    }
}

pub(super) fn bind_interval(interval: &Interval) -> Result<LExpr, SqlError> {
    let Interval {
        value,
        leading_field: None,
        leading_precision: None,
        last_field: None,
        fractional_seconds_precision: None,
    } = interval
    else {
        return Err(unsupported(format!("the interval {interval}")));
    };
    let Expr::Value(v) = value.as_ref() else {
        return Err(unsupported(format!("the interval {interval}")));
    };
    let Value::SingleQuotedString(s) = &v.value else {
        return Err(unsupported(format!("the interval {interval}")));
    };
    if let Some(ms) = s.trim().strip_suffix("ms") {
        return ms
            .trim()
            .parse::<i64>()
            .ok()
            .and_then(|n| n.checked_mul(1_000))
            .map(LExpr::IntervalMicros)
            .ok_or_else(|| unsupported(format!("the interval {interval}")));
    }
    match s.split_whitespace().collect::<Vec<_>>().as_slice() {
        [n, "microsecond" | "microseconds"] => n
            .parse()
            .map(LExpr::IntervalMicros)
            .map_err(|_| unsupported(format!("the interval {interval}"))),
        _ => Err(unsupported(format!("the interval {interval}"))),
    }
}
