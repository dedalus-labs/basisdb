//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A statement sees one immutable set of session parameters.

use crate::temporal::{self, DateOrder, DateStyle, TemporalError};

#[derive(Clone, Debug)]
pub(crate) struct Settings {
    pub seqscan: bool,
    pub order: DateOrder,
    pub style: DateStyle,
    pub zone: String,
    pub intervals: crate::interval::IntervalStyle,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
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
