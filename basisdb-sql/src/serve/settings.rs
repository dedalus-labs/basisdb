//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Each physical connection owns its session overrides and startup defaults.

use super::Transaction;
use pgwire::api::ClientInfo;
use pgwire::api::portal::Format;
use pgwire::api::results::{Response, Tag};
use pgwire::error::PgWireResult;
use sqlparser::ast::{
    ContextModifier, Expr, Reset, ResetStatement, Set, Statement, UnaryOperator, Value,
};

use super::wire::invalid;
use crate::rows::RowError;
use crate::settings::{Change, Settings, display};

pub(super) fn startup(client: &impl ClientInfo) -> PgWireResult<Settings> {
    let mut settings = Settings::default();
    if let Some(role) = client.metadata().get(pgwire::api::METADATA_USER) {
        settings.role.clone_from(role);
        settings.database.clone_from(role);
    }
    if let Some(database) = client.metadata().get(pgwire::api::METADATA_DATABASE) {
        settings.database.clone_from(database);
    }
    // libpq passes server options as -c name=value in the startup packet.
    if let Some(options) = client.metadata().get("options") {
        let mut options = options.split_ascii_whitespace();
        while let Some(opt) = options.next() {
            let Some(pair) = (if opt == "-c" { options.next() } else { opt.strip_prefix("-c") })
            else {
                continue;
            };
            if let Some((name, value)) = pair.split_once('=') {
                Change::parse(&settings, &settings, name, Some(value))
                    .map_err(|e| failure(&e))?
                    .write(&mut settings);
            }
        }
    }
    for (key, value) in client.metadata() {
        if display(&settings, key).is_some() {
            Change::parse(&settings, &settings, key, Some(value))
                .map_err(|e| failure(&e))?
                .write(&mut settings);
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
    pub(super) started: bool,
    pub(super) current: Settings,
    pub(super) permanent: Settings,
}

impl Scope {
    pub(super) fn begin() -> Self {
        let settings = crate::settings::current();
        Self { started: false, current: settings.clone(), permanent: settings }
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
        Expr::Identifier(id) => Ok(id.to_string()),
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

/// SET accepts a list of names. Unlike the string passed to `set_config`, a
/// comma inside one quoted name must never expose an additional schema.
fn schema_name(expr: &Expr) -> PgWireResult<String> {
    let name = match expr {
        Expr::Identifier(id) => crate::bind::ident_name(id),
        Expr::Value(token) => match &token.value {
            Value::SingleQuotedString(value) => value.clone(),
            _ => return Err(invalid("22023", "expected schema name")),
        },
        _ => return Err(invalid("22023", "expected schema name")),
    };
    Ok(crate::catalog::pg::identifier(&name))
}

/// DEFAULT and LOCAL are keywords here. Quoted values remain literal.
fn keyword(expr: &Expr, key: &str) -> bool {
    matches!(expr, Expr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case(key))
}

fn show(settings: &Settings, key: &str, format: &Format) -> PgWireResult<Option<Response>> {
    let (name, value) =
        display(settings, key).ok_or_else(|| failure(&RowError::UnknownSetting(key.into())))?;
    let output = crate::session::Output::Rows {
        columns: vec![(name.into(), crate::logical::LType::Text)],
        rows: vec![vec![basisdb_mvcc::Value::Str(value)]],
    };
    let mut response = super::response(output, format)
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
    format: &Format,
) -> PgWireResult<Option<Response>> {
    if matches!(txn, Transaction::Aborted) {
        return Ok(None);
    }
    if let Statement::ShowVariable { variable } = statement
        && let [key] = variable.as_slice()
    {
        return show(&active(client, txn)?, &key.value, format);
    }
    let name =
        |name| crate::bind::object_name(name).map_err(|e| invalid(e.sqlstate(), &e.to_string()));
    let (key, value, local) = match statement {
        Statement::Set(Set::SingleAssignment { scope, hivevar: false, variable, values })
            if !matches!(scope, Some(ContextModifier::Global)) =>
        {
            let key = name(variable)?;
            let value = match values.as_slice() {
                [v] if keyword(v, "default") => None,
                _ if key.eq_ignore_ascii_case("search_path") => {
                    let names = values.iter().map(schema_name).collect::<PgWireResult<Vec<_>>>()?;
                    Some(names.join(", "))
                }
                _ => Some(values.iter().map(setting).collect::<Result<Vec<_>, _>>()?.join(",")),
            };
            (key, value, matches!(scope, Some(ContextModifier::Local)))
        }
        Statement::Set(Set::SetTimeZone { local, value }) => {
            let reset = keyword(value, "local") || keyword(value, "default");
            ("timezone".into(), (!reset).then(|| setting(value)).transpose()?, *local)
        }
        Statement::Reset(ResetStatement { reset: Reset::ConfigurationParameter(key) }) => {
            (name(key)?, None, false)
        }
        Statement::Reset(ResetStatement { reset: Reset::ALL }) => {
            let mut defaults = startup(client)?;
            if let Transaction::Open { scope, .. } = txn {
                scope.permanent = defaults.clone();
                defaults.read_only = scope.current.read_only;
                defaults.isolation = scope.current.isolation;
                scope.current = defaults;
            } else {
                client.session_extensions().insert(defaults);
            }
            return Ok(Some(Response::Execution(Tag::new("RESET"))));
        }
        _ => return Ok(None),
    };
    let tag = if matches!(statement, Statement::Reset(_)) { "RESET" } else { "SET" };
    let change = Change::parse(&active(client, txn)?, &startup(client)?, &key, value.as_deref())
        .map_err(|e| failure(&e))?;
    publish(client, txn, &change, local)?;
    Ok(Some(Response::Execution(Tag::new(tag))))
}

fn failure(error: &RowError) -> pgwire::error::PgWireError {
    invalid(error.sqlstate(), &error.to_string())
}

pub(super) fn publish(
    client: &impl ClientInfo,
    txn: &mut Transaction,
    change: &Change,
    local: bool,
) -> PgWireResult<()> {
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
    Ok(())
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
