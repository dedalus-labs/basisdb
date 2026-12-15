//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A statement sees one immutable set of session parameters.

mod parameters;

use crate::rows::RowError;
use basisdb_mvcc::Value;
pub(crate) use parameters::{Change, SearchPath, display, entries};
use sqlparser::ast::TransactionIsolationLevel;
use std::cell::RefCell;

use crate::temporal::{self, DateOrder, DateStyle, TemporalError};

#[derive(Clone, Debug)]
pub(crate) struct Settings {
    pub role: String,
    pub database: String,
    pub search_path: SearchPath,
    pub float_digits: u8,
    pub row_security: bool,
    pub restrictions: parameters::Restrictions,
    pub read_only: bool,
    pub isolation: TransactionIsolationLevel,
    pub seqscan: bool,
    pub order: DateOrder,
    pub style: DateStyle,
    pub zone: String,
    pub intervals: crate::interval::IntervalStyle,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            role: "postgres".into(),
            database: "postgres".into(),
            search_path: SearchPath::default(),
            float_digits: 1,
            row_security: true,
            restrictions: parameters::Restrictions::default(),
            read_only: false,
            isolation: TransactionIsolationLevel::ReadCommitted,
            seqscan: true,
            order: DateOrder::Mdy,
            style: DateStyle::Iso,
            zone: "UTC".into(),
            intervals: crate::interval::IntervalStyle::default(),
        }
    }
}

tokio::task_local! {
    pub(crate) static ACTIVE: Settings;
}

/// Direct callers have no connection and use the dialect defaults.
pub(crate) fn current() -> Settings {
    ACTIVE.try_with(Clone::clone).unwrap_or_default()
}

impl Settings {
    /// `DateStyle` can change the display style, the input order, or both.
    pub(crate) fn datestyle(&mut self, setting: &str) -> Result<(), String> {
        let mut style = None;
        let mut order = None;
        for value in setting.split(',') {
            let (next_style, next_order) = match value.trim().to_ascii_lowercase().as_str() {
                "iso" => (Some(DateStyle::Iso), None),
                "sql" => (Some(DateStyle::Sql), None),
                "postgres" | "postgresql" => (Some(DateStyle::Postgres), None),
                "german" => (Some(DateStyle::German), None),
                "mdy" | "us" | "noneuro" => (None, Some(DateOrder::Mdy)),
                "dmy" | "euro" | "european" => (None, Some(DateOrder::Dmy)),
                "ymd" => (None, Some(DateOrder::Ymd)),
                _ => {
                    return Err(format!(
                        "invalid value for parameter \"DateStyle\": \"{setting}\""
                    ));
                }
            };
            if style.is_some() && next_style.is_some() && style != next_style
                || order.is_some() && next_order.is_some() && order != next_order
            {
                return Err("conflicting date style specifications".into());
            }
            style = style.or(next_style);
            order = order.or(next_order);
        }
        if let Some(style) = style {
            self.style = style;
        }
        if let Some(order) = order {
            self.order = order;
        } else if style == Some(DateStyle::German) {
            self.order = DateOrder::Dmy;
        }
        Ok(())
    }

    pub(crate) fn today(&self) -> Result<i64, TemporalError> {
        let local = temporal::local_timestamp(crate::bind::START.get(), &self.zone)?;
        Ok(temporal::date_from_micros(local))
    }
}

/// The server installs this scope only for a top-level scalar SELECT.
/// Delay publishing its mutation until execution and encoding both succeed.
pub(crate) struct Pending {
    pub startup: Settings,
    pub change: RefCell<Option<(Change, bool)>>,
}

tokio::task_local! {
    pub(crate) static PENDING: Pending;
}

pub(crate) fn get(key: &str, missing_ok: bool) -> Result<Value, RowError> {
    match display(&current(), key) {
        Some((_, value)) => Ok(Value::Str(value)),
        None if missing_ok => Ok(Value::Null),
        None => Err(RowError::UnknownSetting(key.into())),
    }
}

pub(crate) fn set(key: &str, value: Option<&str>, local: bool) -> Result<Value, RowError> {
    PENDING
        .try_with(|pending| {
            let mut next = current();
            let change = Change::parse(&next, &pending.startup, key, value)?;
            let mut slot = pending.change.borrow_mut();
            if slot.is_some() {
                return Err(RowError::Unsupported("multiple setting changes in one SELECT".into()));
            }
            change.write(&mut next);
            let (_, text) =
                display(&next, key).ok_or_else(|| RowError::UnknownSetting(key.into()))?;
            *slot = Some((change, local));
            Ok(Value::Str(text))
        })
        .map_err(|_| RowError::Unsupported("set_config outside a scalar SELECT".into()))?
}

/// SQL serves the active store. PostgreSQL-style recovery replicas cannot
/// open a SQL session here.
pub(crate) fn in_recovery() -> bool {
    false
}
