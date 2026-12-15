//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SET, SHOW, `pg_settings` and scalar configuration calls share a catalog.
//! Fixed settings accept only values the engine actually implements.

use basisdb_mvcc::Value;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use super::Settings;
use crate::interval::IntervalStyle;
use crate::rows::RowError;
use crate::temporal::{DateOrder, DateStyle};

const PARAMETERS: &[&str] = &[
    "DateStyle",
    "IntervalStyle",
    "TimeZone",
    "search_path",
    "enable_seqscan",
    "extra_float_digits",
    "synchronize_seqscans",
    "row_security",
    "standard_conforming_strings",
    "statement_timeout",
    "lock_timeout",
    "idle_in_transaction_session_timeout",
    "transaction_read_only",
    "transaction_isolation",
    "restrict_nonsystem_relation_kind",
];

#[derive(Clone, Debug)]
pub(crate) struct SearchPath {
    text: String,
    // Only schemas present in this database enter name resolution.
    names: Vec<&'static str>,
}

impl Default for SearchPath {
    fn default() -> Self {
        Self { text: r#""$user", public"#.into(), names: vec!["public"] }
    }
}

impl SearchPath {
    pub(crate) fn public(&self) -> bool {
        self.names.contains(&"public")
    }

    pub(crate) fn schemas(&self, implicit: bool) -> Value {
        let catalog = (implicit && !self.names.contains(&"pg_catalog")).then_some("pg_catalog");
        Value::List(
            catalog
                .into_iter()
                .chain(self.names.iter().copied())
                .map(|schema| Value::Str(schema.into()))
                .collect(),
        )
    }

    fn parse(text: &str, role: &str) -> Option<Self> {
        let mut parser = Parser::new(&PostgreSqlDialect {}).try_with_sql(text).ok()?;
        let mut names = vec![];
        if parser.peek_token().token != Token::EOF {
            loop {
                let name = match &parser.peek_token().token {
                    Token::Placeholder(value) if value == "$user" => {
                        parser.next_token();
                        "$user".into()
                    }
                    Token::Word(_) => crate::bind::ident_name(&parser.parse_identifier().ok()?),
                    _ => return None,
                };
                let schema = match name.as_str() {
                    "$user" => role,
                    name => name,
                };
                let present = match schema {
                    "public" => Some("public"),
                    "pg_catalog" => Some("pg_catalog"),
                    _ => None,
                };
                if let Some(name) = present
                    && !names.contains(&name)
                {
                    names.push(name);
                }
                match parser.next_token().token {
                    Token::EOF => break,
                    Token::Comma => {}
                    _ => return None,
                }
            }
        }
        Some(Self { text: text.to_owned(), names })
    }
}

fn boolean(value: bool) -> String {
    if value { "on" } else { "off" }.into()
}

pub(crate) fn display(settings: &Settings, key: &str) -> Option<(&'static str, String)> {
    let &name = PARAMETERS.iter().find(|n| n.eq_ignore_ascii_case(key))?;
    let value = match name {
        "DateStyle" => {
            let style = match settings.style {
                DateStyle::Iso => "ISO",
                DateStyle::Sql => "SQL",
                DateStyle::Postgres => "Postgres",
                DateStyle::German => "German",
            };
            let order = match settings.order {
                DateOrder::Mdy => "MDY",
                DateOrder::Dmy => "DMY",
                DateOrder::Ymd => "YMD",
            };
            format!("{style}, {order}")
        }
        "IntervalStyle" => match settings.intervals {
            IntervalStyle::Postgres => "postgres",
            IntervalStyle::PostgresVerbose => "postgres_verbose",
            IntervalStyle::SqlStandard => "sql_standard",
            IntervalStyle::Iso8601 => "iso_8601",
        }
        .into(),
        "TimeZone" => settings.zone.clone(),
        "search_path" => settings.search_path.text.clone(),
        "enable_seqscan" => boolean(settings.seqscan),
        "extra_float_digits" => settings.float_digits.to_string(),
        "synchronize_seqscans" => "off".into(),
        "row_security" => boolean(settings.row_security),
        "standard_conforming_strings" => "on".into(),
        "statement_timeout" | "lock_timeout" | "idle_in_transaction_session_timeout" => "0".into(),
        "transaction_read_only" => boolean(settings.read_only),
        "transaction_isolation" => settings.isolation.to_string().to_ascii_lowercase(),
        "restrict_nonsystem_relation_kind" => settings.restrictions.text().into(),
        _ => unreachable!("every registered setting has a representation"),
    };
    Some((name, value))
}

pub(crate) fn entries() -> Vec<(&'static str, String)> {
    let settings = super::current();
    PARAMETERS.iter().filter_map(|name| display(&settings, name)).collect()
}

/// A typed delta prevents SET of one parameter from promoting an unrelated
/// SET LOCAL into the next transaction.
pub(crate) enum Change {
    SeqScan(bool),
    Date(DateStyle, DateOrder),
    Zone(String),
    Intervals(IntervalStyle),
    SearchPath(SearchPath),
    FloatDigits(u8),
    RowSecurity(bool),
    Restrictions(Restrictions),
    Fixed,
}

impl Change {
    pub(crate) fn write(&self, settings: &mut Settings) {
        match self {
            Self::SeqScan(on) => settings.seqscan = *on,
            Self::Date(style, order) => {
                settings.style = *style;
                settings.order = *order;
            }
            Self::Zone(zone) => settings.zone.clone_from(zone),
            Self::Intervals(style) => settings.intervals = *style,
            Self::SearchPath(path) => settings.search_path.clone_from(path),
            Self::FloatDigits(n) => settings.float_digits = *n,
            Self::RowSecurity(on) => settings.row_security = *on,
            Self::Restrictions(kinds) => settings.restrictions = *kinds,
            Self::Fixed => {}
        }
    }

    pub(crate) fn parse(
        current: &Settings,
        startup: &Settings,
        key: &str,
        value: Option<&str>,
    ) -> Result<Self, RowError> {
        let (name, default) =
            display(startup, key).ok_or_else(|| RowError::UnknownSetting(key.to_owned()))?;
        let value = value.unwrap_or(&default);
        let invalid = || RowError::InvalidSetting { name, value: value.to_owned() };
        let boolean = || match value.to_ascii_lowercase().as_str() {
            "on" | "1" | "true" | "yes" => Ok(true),
            "off" | "0" | "false" | "no" => Ok(false),
            _ => Err(invalid()),
        };
        Ok(match name {
            "DateStyle" => {
                let mut next = current.clone();
                next.datestyle(value).map_err(|_| invalid())?;
                Self::Date(next.style, next.order)
            }
            "TimeZone" => Self::Zone(timezone(value).ok_or_else(invalid)?),
            "IntervalStyle" => Self::Intervals(match value.to_ascii_lowercase().as_str() {
                "postgres" => IntervalStyle::Postgres,
                "postgres_verbose" => IntervalStyle::PostgresVerbose,
                "sql_standard" => IntervalStyle::SqlStandard,
                "iso_8601" => IntervalStyle::Iso8601,
                _ => return Err(invalid()),
            }),
            "search_path" => {
                Self::SearchPath(SearchPath::parse(value, &current.role).ok_or_else(invalid)?)
            }
            "enable_seqscan" => Self::SeqScan(boolean()?),
            "row_security" => Self::RowSecurity(boolean()?),
            // Positive values all use shortest round-trip float output.
            "extra_float_digits" => Self::FloatDigits(
                value.parse::<u8>().ok().filter(|n| (1..=3).contains(n)).ok_or_else(invalid)?,
            ),
            "standard_conforming_strings" if boolean()? => Self::Fixed,
            "synchronize_seqscans" if !boolean()? => Self::Fixed,
            "statement_timeout" | "lock_timeout" | "idle_in_transaction_session_timeout"
                if matches!(value, "0" | "0ms" | "0s") =>
            {
                Self::Fixed
            }
            "restrict_nonsystem_relation_kind" => {
                Self::Restrictions(Restrictions::parse(value).ok_or_else(invalid)?)
            }
            _ => return Err(invalid()),
        })
    }
}

/// `pg_dump` can instruct the executor to refuse user views and foreign
/// tables while continuing to inspect the corresponding catalog rows.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Restrictions {
    pub views: bool,
    foreign_tables: bool,
}

impl Restrictions {
    fn parse(value: &str) -> Option<Self> {
        let mut kinds = Self::default();
        if !value.trim().is_empty() {
            for item in value.split(',') {
                match item.trim().to_ascii_lowercase().as_str() {
                    "view" => kinds.views = true,
                    "foreign-table" => kinds.foreign_tables = true,
                    _ => return None,
                }
            }
        }
        Some(kinds)
    }

    fn text(self) -> &'static str {
        match (self.views, self.foreign_tables) {
            (false, false) => "",
            (true, false) => "view",
            (false, true) => "foreign-table",
            (true, true) => "view, foreign-table",
        }
    }
}

/// Decimal hours are positive east of UTC. Convert just those inputs to
/// a POSIX offset. The session zone resolver already handles HH:MM names.
fn timezone(text: &str) -> Option<String> {
    use bigdecimal::{BigDecimal, ToPrimitive};
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let zone = if digits.contains('.') && digits.bytes().all(|b| b == b'.' || b.is_ascii_digit()) {
        let hours = text.parse::<BigDecimal>().ok()?;
        let seconds = (hours * 3600_i32).to_i32()?;
        let sign = if seconds < 0 { '+' } else { '-' };
        let n = seconds.unsigned_abs();
        format!("{sign}{:02}:{:02}:{:02}", n / 3600, n / 60 % 60, n % 60)
    } else {
        text.to_owned()
    };
    crate::temporal::local_timestamp(0, &zone).ok()?;
    Some(zone)
}
