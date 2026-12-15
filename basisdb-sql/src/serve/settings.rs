//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Each physical connection owns its session overrides and startup defaults.

use super::Transaction;
use pgwire::api::ClientInfo;
use pgwire::api::results::{Response, Tag};
use pgwire::error::PgWireResult;
use sqlparser::ast::{
    ContextModifier, Expr, Reset, ResetStatement, Set, Statement, UnaryOperator, Value,
};

use super::wire::invalid;
use crate::settings::Settings;

fn startup(client: &impl ClientInfo) -> PgWireResult<Settings> {
    let mut settings = Settings::default();
    // libpq passes server options as -c name=value in the startup packet.
    if let Some(options) = client.metadata().get("options") {
        let mut options = options.split_ascii_whitespace();
        while let Some(opt) = options.next() {
            let Some(pair) = (if opt == "-c" { options.next() } else { opt.strip_prefix("-c") })
            else {
                continue;
            };
            if let Some((name, value)) = pair.split_once('=')
                && name.eq_ignore_ascii_case("intervalstyle")
            {
                settings.intervals = interval_style(value)?;
            }
        }
    }
    for (key, value) in client.metadata() {
        if key.eq_ignore_ascii_case("datestyle") {
            settings.datestyle(value).map_err(|e| invalid("22023", &e))?;
        }
        if key.eq_ignore_ascii_case("timezone") {
            settings.zone = timezone(value)?;
        }
    }
    Ok(settings)
}

pub(super) fn session(client: &impl ClientInfo) -> PgWireResult<Settings> {
    if let Some(txn) = client.session_extensions().get::<Transaction>()
        && let Transaction::Open { scope, .. } = txn.as_ref()
    {
        return Ok(scope.current.clone());
    }
    if let Some(current) = client.session_extensions().get::<Settings>() {
        return Ok((*current).clone());
    }
    let settings = startup(client)?;
    client.session_extensions().insert(settings.clone());
    Ok(settings)
}

/// A transaction can commit permanent changes while discarding SET LOCAL.
/// Both views begin with the session settings, and rollback drops both.
pub(super) struct Scope {
    pub(super) current: Settings,
    pub(super) permanent: Settings,
}

impl Scope {
    pub(super) fn begin() -> Self {
        let settings = crate::settings::current();
        Self { current: settings.clone(), permanent: settings }
    }
}

/// Evaluate one statement against the effective settings even when the
/// transaction has been taken out of the socket for execution.
pub(super) fn active(client: &impl ClientInfo, txn: &Transaction) -> PgWireResult<Settings> {
    match txn {
        Transaction::Open { scope, .. } => Ok(scope.current.clone()),
        _ => session(client),
    }
}

fn setting(expr: &Expr) -> PgWireResult<String> {
    match expr {
        Expr::Identifier(id) => Ok(id.value.clone()),
        Expr::Value(v) => match &v.value {
            Value::Boolean(v) => Ok(v.to_string()),
            Value::SingleQuotedString(text) | Value::Number(text, false) => Ok(text.clone()),
            _ => Err(invalid("22023", "expected a setting value")),
        },
        Expr::UnaryOp { op: op @ (UnaryOperator::Plus | UnaryOperator::Minus), expr: value } => {
            if let Expr::Value(v) = value.as_ref()
                && let Value::Number(digits, false) = &v.value
            {
                return Ok(format!("{op}{digits}"));
            }
            Err(invalid("22023", "expected signed numeric value"))
        }
        _ => Err(invalid("22023", "expected a string, identifier or number")),
    }
}

/// Decimal hours are positive east of UTC. Convert just those inputs to
/// a POSIX offset. The session zone resolver already handles HH:MM names.
fn timezone(text: &str) -> PgWireResult<String> {
    use bigdecimal::{BigDecimal, ToPrimitive};

    let bad = || invalid("22023", &format!("invalid value for parameter \"TimeZone\": \"{text}\""));
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let zone = if digits.contains('.') && digits.bytes().all(|b| b == b'.' || b.is_ascii_digit()) {
        let hours = text.parse::<BigDecimal>().map_err(|_| bad())?;
        let seconds = (hours * 3600_i32).to_i32().ok_or_else(bad)?;
        let sign = if seconds < 0 { '+' } else { '-' };
        let n = seconds.unsigned_abs();
        format!("{sign}{:02}:{:02}:{:02}", n / 3600, n / 60 % 60, n % 60)
    } else {
        text.to_owned()
    };
    crate::temporal::local_timestamp(0, &zone).map_err(|_| bad())?;
    Ok(zone)
}

enum Change {
    SeqScan(bool),
    Date(crate::temporal::DateStyle, crate::temporal::DateOrder),
    Zone(String),
    Intervals(crate::interval::IntervalStyle),
}

impl Change {
    fn write(&self, settings: &mut Settings) {
        match self {
            Self::SeqScan(on) => settings.seqscan = *on,
            Self::Date(style, order) => {
                settings.style = *style;
                settings.order = *order;
            }
            Self::Zone(zone) => settings.zone.clone_from(zone),
            Self::Intervals(intervals) => settings.intervals = *intervals,
        }
    }
}

/// DEFAULT and LOCAL are keywords here. Quoted values remain literal.
fn keyword(expr: &Expr, key: &str) -> bool {
    matches!(expr, Expr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case(key))
}

fn display(settings: &Settings, key: &str) -> Option<(&'static str, String)> {
    use crate::temporal::{DateOrder, DateStyle};
    match key.to_ascii_lowercase().as_str() {
        "timezone" => Some(("TimeZone", settings.zone.clone())),
        "datestyle" => {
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
            Some(("DateStyle", format!("{style}, {order}")))
        }
        _ => None,
    }
}

fn show(settings: &Settings, key: &str) -> PgWireResult<Option<Response>> {
    let Some((name, value)) = display(settings, key) else { return Ok(None) };
    let output = crate::session::Output::Rows {
        columns: vec![(name.into(), crate::logical::LType::Text)],
        rows: vec![vec![basisdb_mvcc::Value::Str(value)]],
    };
    let mut response = super::response(output, &pgwire::api::portal::Format::UnifiedText)
        .map_err(|error| invalid(error.sqlstate(), &error.to_string()))?;
    if let Response::Query(query) = &mut response {
        query.set_command_tag("SHOW");
    }
    Ok(Some(response))
}

pub(super) fn apply(
    client: &impl ClientInfo,
    statement: &Statement,
    txn: &mut Transaction,
) -> PgWireResult<Option<Response>> {
    if matches!(txn, Transaction::Aborted) {
        return Ok(None);
    }
    if let Statement::ShowVariable { variable } = statement
        && let [key] = variable.as_slice()
    {
        return show(&active(client, txn)?, &key.value);
    }
    let name =
        |name| crate::bind::object_name(name).map_err(|e| invalid(e.sqlstate(), &e.to_string()));
    let (key, value, local) = match statement {
        Statement::Set(Set::SingleAssignment { scope, hivevar: false, variable, values })
            if !matches!(scope, Some(ContextModifier::Global)) =>
        {
            let value = match values.as_slice() {
                [v] if keyword(v, "default") => None,
                _ => Some(values.iter().map(setting).collect::<Result<Vec<_>, _>>()?.join(",")),
            };
            (name(variable)?, value, matches!(scope, Some(ContextModifier::Local)))
        }
        Statement::Set(Set::SetTimeZone { local, value }) => {
            let reset = keyword(value, "local") || keyword(value, "default");
            ("timezone".into(), (!reset).then(|| setting(value)).transpose()?, *local)
        }
        Statement::Reset(ResetStatement { reset: Reset::ConfigurationParameter(key) }) => {
            (name(key)?, None, false)
        }
        _ => return Ok(None),
    };
    let tag = if matches!(statement, Statement::Reset(_)) { "RESET" } else { "SET" };
    let change = match (key.as_str(), value.as_deref()) {
        ("enable_seqscan", value) => {
            Change::SeqScan(match value.map(str::to_ascii_lowercase).as_deref() {
                None | Some("on" | "true" | "yes" | "1") => true,
                Some("off" | "false" | "no" | "0") => false,
                _ => return Err(invalid("22023", "invalid value for enable_seqscan")),
            })
        }
        ("datestyle", value) => {
            let mut next = if value.is_some() { active(client, txn)? } else { startup(client)? };
            if let Some(text) = value {
                next.datestyle(text).map_err(|e| invalid("22023", &e))?;
            }
            Change::Date(next.style, next.order)
        }
        ("timezone", Some(v)) => Change::Zone(timezone(v)?),
        ("timezone", None) => Change::Zone(startup(client)?.zone),
        ("intervalstyle", Some(v)) => Change::Intervals(interval_style(v)?),
        ("intervalstyle", None) => Change::Intervals(startup(client)?.intervals),
        _ => return Ok(None),
    };
    if let Transaction::Open { scope, .. } = txn {
        if !local {
            change.write(&mut scope.permanent);
        }
        change.write(&mut scope.current);
    } else if !local {
        let mut next = session(client)?;
        change.write(&mut next);
        client.session_extensions().insert(next);
    }
    Ok(Some(Response::Execution(Tag::new(tag))))
}

fn interval_style(text: &str) -> PgWireResult<crate::interval::IntervalStyle> {
    use crate::interval::IntervalStyle;
    match text.to_ascii_lowercase().as_str() {
        "postgres" => Ok(IntervalStyle::Postgres),
        "postgres_verbose" => Ok(IntervalStyle::PostgresVerbose),
        "sql_standard" => Ok(IntervalStyle::SqlStandard),
        "iso_8601" => Ok(IntervalStyle::Iso8601),
        _ => Err(invalid("22023", "invalid IntervalStyle")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn show_preserves_the_canonical_name_and_effective_settings() -> Result<(), String> {
        let mut settings = Settings::default();
        assert_eq!(display(&settings, "datetime"), None);
        assert_eq!(display(&settings, "timezone"), Some(("TimeZone", "UTC".into())));
        assert_eq!(display(&settings, "DateStyle"), Some(("DateStyle", "ISO, MDY".into())));
        settings.datestyle("German")?;
        assert_eq!(display(&settings, "DATESTYLE"), Some(("DateStyle", "German, DMY".into())));
        settings.datestyle("Postgres, ymd")?;
        assert_eq!(display(&settings, "datestyle"), Some(("DateStyle", "Postgres, YMD".into())));
        Ok(())
    }
}
