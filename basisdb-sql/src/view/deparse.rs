//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Canonical view text uses bound values, expanded columns and explicit
//! aliases. Only the spelling of equivalent timezone calls needs the AST.

use sqlparser::ast::{Expr, Ident, Query, SelectItem, SetExpr, Spanned};
use sqlparser::keywords::ALL_KEYWORDS;

use super::Source;
use crate::catalog::pg::identifier;
use crate::error::{SqlError, unsupported};
use crate::interval::Interval;
use crate::logical::{Function, LExpr, LType, Literal, Logical, SortKey};
use crate::rows::RowError;
use crate::settings::Settings;

// A keyword can be an unquoted alias, but in expression position it can
// become a different value (for example, a column called "true").
fn reference(name: &str) -> String {
    if ALL_KEYWORDS.binary_search(&name.to_ascii_uppercase().as_str()).is_ok() {
        return Ident::with_quote('"', name).to_string();
    }
    identifier(name)
}

pub(super) fn definition(
    query: &Query,
    logical: &Logical,
    table: Option<&Source>,
    settings: &Settings,
) -> Result<String, RowError> {
    let visible = logical.columns().len();
    let (project, keys) = match logical {
        Logical::Sort { input, keys } => (input.as_ref(), keys.as_slice()),
        Logical::Project { input, .. } => match input.as_ref() {
            Logical::Sort { input, keys } => (input.as_ref(), keys.as_slice()),
            _ => (logical, &[][..]),
        },
        _ => return Err(unsupported("this view plan").into()),
    };
    let (SetExpr::Select(select), Logical::Project { input, exprs }) =
        (query.body.as_ref(), project)
    else {
        return Err(unsupported("views other than a simple projection").into());
    };
    let from = source(input, table, settings)?;
    let order = ordering(keys, exprs, visible, table, settings)?;
    let exprs =
        exprs.get(..visible).ok_or_else(|| RowError::Corrupt("invalid ordered view".into()))?;
    let mut sql = Vec::with_capacity(exprs.len());
    let mut bound = exprs.iter();
    for item in &select.projection {
        let (syntax, width) = match item {
            SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => {
                let mut source = expr;
                while let Expr::Nested(inner) = source {
                    source = inner;
                }
                (ZoneSyntax::of(source), 1)
            }
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                (ZoneSyntax::Call, table.map_or(0, |t| t.columns.len()))
            }
            SelectItem::ExprWithAliases { .. } => {
                return Err(unsupported("this view projection").into());
            }
        };
        for _ in 0..width {
            let Some((name, expr)) = bound.next() else {
                return Err(RowError::Corrupt("missing view column".into()));
            };
            let body = expression(expr, table, settings, syntax)?;
            let alias = identifier(name);
            sql.push(if matches!(expr, LExpr::Column { .. }) && body == reference(name) {
                body
            } else {
                format!("{body} AS {alias}")
            });
        }
    }
    if bound.next().is_some() || sql.is_empty() {
        return Err(RowError::Corrupt("wrong view column count".into()));
    }
    Ok(format!(" SELECT {}{from}{order};", sql.join(",\n    ")))
}

fn expression(
    expr: &LExpr,
    table: Option<&Source>,
    settings: &Settings,
    syntax: ZoneSyntax,
) -> Result<String, RowError> {
    Ok(match expr {
        LExpr::Column { index, .. } => {
            let column = table
                .and_then(|t| t.columns.get(*index))
                .ok_or_else(|| RowError::Corrupt("unknown view column".into()))?;
            reference(&column.0)
        }
        LExpr::Lit(value @ (Literal::Int(_) | Literal::Decimal(_) | Literal::Null)) => {
            value.to_string()
        }
        LExpr::Typed { value: Literal::Float(number), ty: LType::Double } => {
            format!("'{}'::double precision", number.get())
        }
        LExpr::Typed { value: Literal::Int(n), ty } if ty.is_integer() => format!("'{n}'::{ty}"),
        LExpr::Member { expr, query } => {
            let Logical::Project { input, exprs } = query.as_ref() else {
                return Err(unsupported("this membership subquery in a view").into());
            };
            let [(_, inner)] = exprs.as_slice() else {
                return Err(unsupported("a multi-column membership subquery").into());
            };
            let target = expression(expr, table, settings, ZoneSyntax::Call)?;
            let select = expression(inner, table, settings, ZoneSyntax::Call)?;
            let from = source(input, table, settings)?;
            format!("({target} IN (SELECT {select}{from}))")
        }
        LExpr::Lit(Literal::Bool(value)) => value.to_string(),
        LExpr::Lit(value @ Literal::Text(_))
        | LExpr::Typed { value: value @ Literal::Text(_), ty: LType::Text } => {
            format!("{value}::text")
        }
        LExpr::Typed {
            value: Literal::Timestamp(micros),
            ty: LType::Timestamp | LType::Timestamptz,
        } => {
            let zone = (expr.ty() == LType::Timestamptz).then_some(settings.zone.as_str());
            let text = crate::temporal::format_timestamp_with(
                *micros,
                settings.style,
                settings.order,
                zone,
            )
            .map_err(SqlError::from)?;
            format!("{}::{}", Literal::Text(text), expr.ty())
        }
        LExpr::IntervalMicros(micros) => {
            let interval = Interval { micros: *micros, ..Interval::default() };
            format!("{}::interval", Literal::Text(interval.format(settings.intervals)))
        }
        LExpr::Typed { value: Literal::Bytes(value), ty: LType::Interval } => {
            let interval = Interval::decode(value)?;
            format!("{}::interval", Literal::Text(interval.format(settings.intervals)))
        }
        LExpr::Call { function: Function::Timezone(_), args } => {
            syntax.render(args, table, settings)?
        }
        _ => operation(expr, |child| expression(child, table, settings, ZoneSyntax::Call))?,
    })
}

#[derive(Clone, Copy)]
enum ZoneSyntax {
    Call,
    At,
    Local,
}

impl ZoneSyntax {
    fn of(expr: &Expr) -> Self {
        let Expr::AtTimeZone { time_zone, .. } = expr else { return Self::Call };
        // parse_sql expands LOCAL into one synthetic current_setting call.
        // Every token it generated retains the single LOCAL token's span.
        if let Expr::Function(f) = time_zone.as_ref()
            && f.name.span() == f.args.span()
        {
            return Self::Local;
        }
        Self::At
    }

    fn render(
        self,
        args: &[LExpr],
        table: Option<&Source>,
        settings: &Settings,
    ) -> Result<String, RowError> {
        let [zone, time] = args else {
            return Err(unsupported("timezone arguments in a view").into());
        };
        let time = expression(time, table, settings, Self::Call)?;
        if matches!(zone, LExpr::Call { function: Function::SessionZone, .. }) {
            return Ok(match self {
                Self::Local => format!("({time} AT LOCAL)"),
                Self::Call => format!("timezone({time})"),
                Self::At => format!("({time} AT TIME ZONE current_setting('TimeZone'::text))"),
            });
        }
        let zone = expression(zone, table, settings, Self::Call)?;
        Ok(match self {
            Self::At => format!("({time} AT TIME ZONE {zone})"),
            Self::Call => format!("timezone({zone}, {time})"),
            Self::Local => return Err(RowError::Corrupt("AT LOCAL has an explicit zone".into())),
        })
    }
}

fn source(
    input: &Logical,
    table: Option<&Source>,
    settings: &Settings,
) -> Result<String, RowError> {
    let (source, predicate) = match input {
        Logical::Filter { input, pred } if table.is_some() => (input.as_ref(), Some(pred)),
        input => (input, None),
    };
    // A stored dependency belongs to public. A caller with an empty
    // search path must still receive SQL it can execute after restore.
    let schema = if settings.search_path.public() { "" } else { "public." };
    let mut from = match (source, table) {
        (Logical::Unit, None) => String::new(),
        (Logical::Scan { table: name, .. }, Some(desc)) if *name == desc.name => {
            format!("\n   FROM {schema}{}", reference(name))
        }
        (Logical::Common(_), Some(desc)) => format!("\n   FROM {schema}{}", reference(&desc.name)),
        _ => return Err(unsupported("this view input").into()),
    };
    if let Some(predicate) = predicate {
        from.push_str("\n  WHERE ");
        from.push_str(&expression(predicate, table, settings, ZoneSyntax::Call)?);
    }
    Ok(from)
}

fn ordering(
    keys: &[SortKey],
    exprs: &[(String, LExpr)],
    visible: usize,
    table: Option<&Source>,
    settings: &Settings,
) -> Result<String, RowError> {
    if keys.is_empty() {
        return Ok(String::new());
    }
    let mut order = Vec::with_capacity(keys.len());
    for key in keys {
        let (_, expr) = exprs
            .get(key.column)
            .ok_or_else(|| RowError::Corrupt("missing view sort column".into()))?;
        let mut text = expression(expr, table, settings, ZoneSyntax::Call)?;
        // ORDER BY resolves output aliases first. A visible slot can
        // always use its ordinal, a hidden column needs its qualifier.
        let shadowed = exprs
            .iter()
            .take(visible)
            .any(|(name, other)| reference(name) == text && other != expr);
        if key.column < visible && (shadowed || !matches!(expr, LExpr::Column { .. })) {
            text = (key.column + 1).to_string();
        } else if shadowed && let Some(table) = table {
            text = format!("{}.{text}", reference(&table.name));
        }
        if key.desc {
            text.push_str(" DESC");
        }
        if key.nulls_first != key.desc {
            text.push_str(if key.nulls_first { " NULLS FIRST" } else { " NULLS LAST" });
        }
        order.push(text);
    }
    Ok(format!("\n  ORDER BY {}", order.join(", ")))
}

/// Parenthesize each operator. Rebinding must preserve both precedence and
/// the distinction between UNKNOWN and FALSE in every nested predicate.
fn operation(
    expr: &LExpr,
    render: impl Fn(&LExpr) -> Result<String, RowError>,
) -> Result<String, RowError> {
    let body = match expr {
        LExpr::Cmp { op, left, right } => format!("{} {op} {}", render(left)?, render(right)?),
        LExpr::And(items) | LExpr::Or(items) => {
            let join = if matches!(expr, LExpr::Or(_)) { " OR " } else { " AND " };
            items.iter().map(render).collect::<Result<Vec<_>, _>>()?.join(join)
        }
        LExpr::In(target, items) => {
            let target = render(target)?;
            let list = items.iter().map(render).collect::<Result<Vec<_>, _>>()?;
            format!("{target} IN ({})", list.join(", "))
        }
        LExpr::Not(expr) => format!("NOT {}", render(expr)?),
        LExpr::IsNull { expr, negated } => {
            let test = if *negated { "IS NOT NULL" } else { "IS NULL" };
            format!("{} {test}", render(expr)?)
        }
        LExpr::Between { expr, low, high } => {
            format!("{} BETWEEN {} AND {}", render(expr)?, render(low)?, render(high)?)
        }
        LExpr::Like { expr, pattern } => {
            format!("{} LIKE {}", render(expr)?, Literal::Text(pattern.clone()))
        }
        _ => return Err(unsupported("this view expression").into()),
    };
    Ok(format!("({body})"))
}
