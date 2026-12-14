//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Name resolution stops at the nearest scope that owns the name.
//! Every occurrence has a separate slot range, including self joins.

use sqlparser::ast::{
    Expr, Ident, JoinConstraint, JoinOperator, Query, TableFactor, TableWithJoins,
};

use super::expr::{Exprs, boolean};
use super::{Lookup, ident_name, query, reject, table};
use crate::catalog::TableSchema;
use crate::error::{SqlError, unsupported};
use crate::logical::{JoinKind, LExpr, LType, Literal, Logical};

pub(super) struct Field {
    pub relation: String,
    pub name: String,
    pub ty: LType,
}

#[derive(Default)]
pub(super) struct Scope<'a> {
    pub fields: Vec<Field>,
    pub lookup: Option<Lookup<'a>>,
    pub outer: Option<&'a Scope<'a>>,
}

impl Scope<'_> {
    pub(super) fn table(name: &str, columns: impl Iterator<Item = (String, LType)>) -> Self {
        let fields =
            columns.map(|(column, ty)| Field { relation: name.into(), name: column, ty }).collect();
        Self { fields, ..Self::default() }
    }

    pub(super) fn resolve(&self, qualifier: Option<&Ident>, id: &Ident) -> Result<LExpr, SqlError> {
        let name = ident_name(id);
        let relation = qualifier.map(ident_name);
        let mut scope = self;
        let mut depth = 0;
        loop {
            let owns = |f: &Field| relation.as_ref().is_none_or(|n| *n == f.relation);
            let mut found =
                scope.fields.iter().enumerate().filter(|(_, f)| owns(f) && f.name == name);
            if let Some((index, field)) = found.next() {
                if found.next().is_some() {
                    return Err(SqlError::Ambiguous(name));
                }
                return Ok(if depth == 0 {
                    LExpr::Column { index, ty: field.ty }
                } else {
                    LExpr::Capture { depth: depth - 1, index, ty: field.ty }
                });
            }
            if relation.is_some() && scope.fields.iter().any(owns) {
                return Err(SqlError::UnknownColumn(name));
            }
            let Some(parent) = scope.outer else {
                return Err(match relation {
                    Some(table) => SqlError::UnknownTable(table),
                    None => SqlError::UnknownColumn(name),
                });
            };
            depth += 1;
            scope = parent;
        }
    }

    pub(super) fn subquery(&self, query: &Query) -> Result<Box<Logical>, SqlError> {
        let lookup = self.lookup.ok_or_else(|| unsupported("subqueries in this expression"))?;
        query::bind_in(query, lookup, Some(self)).map(Box::new)
    }

    pub(super) fn expand(&self, relation: Option<&str>) -> Result<Vec<(String, Expr)>, SqlError> {
        let mut items = Vec::new();
        for f in &self.fields {
            if relation.is_none_or(|r| r == f.relation) {
                let path =
                    vec![Ident::with_quote('"', &f.relation), Ident::with_quote('"', &f.name)];
                items.push((f.name.clone(), Expr::CompoundIdentifier(path)));
            }
        }
        if items.is_empty() {
            return Err(match relation {
                Some(r) => SqlError::UnknownTable(r.into()),
                None => SqlError::Syntax("SELECT * needs a FROM item".into()),
            });
        }
        Ok(items)
    }

    fn append(&mut self, fields: Vec<Field>) -> Result<(), SqlError> {
        for field in &fields {
            if self.fields.iter().any(|f| f.relation == field.relation) {
                return Err(SqlError::DuplicateRelation(field.relation.clone()));
            }
        }
        self.fields.extend(fields);
        Ok(())
    }
}

fn scan(
    relation: &TableFactor,
    lookup: Lookup<'_>,
    multiple: bool,
    sibling: Option<&Scope<'_>>,
) -> Result<(Logical, Vec<Field>), SqlError> {
    if let TableFactor::Derived { lateral, subquery, alias: Some(alias), sample: None } = relation {
        let captures = if *lateral {
            Some(sibling.ok_or_else(|| unsupported("LATERAL without a left input"))?)
        } else {
            None
        };
        let plan = query::bind_in(subquery, lookup, captures)?;
        if plan.table().is_some_and(|name| matches!(lookup(name), Some(TableSchema::Documents))) {
            return Err(unsupported("FROM items other than a table"));
        }
        let name = ident_name(&alias.name);
        let mut fields =
            Scope::table(&name, plan.columns().iter().map(|(n, e)| (n.clone(), e.ty()))).fields;
        rename(alias, &mut fields)?;
        return Ok((plan, fields));
    }
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = relation
    else {
        return Err(unsupported("FROM items other than a table"));
    };
    reject(&[
        (args.is_some(), "table functions"),
        (!with_hints.is_empty(), "table hints"),
        (version.is_some(), "time travel"),
        (*with_ordinality, "WITH ORDINALITY"),
        (!partitions.is_empty(), "PARTITION"),
        (json_path.is_some(), "JSON paths on tables"),
        (sample.is_some(), "TABLESAMPLE"),
        (!index_directives.is_empty(), "index hints"),
        (inheritance.is_some(), "ONLY"),
    ])?;
    let (table, schema) = table(name, lookup)?;
    if multiple && matches!(schema, TableSchema::Documents) {
        return Err(unsupported("joins"));
    }
    let label = alias.as_ref().map_or_else(|| table.clone(), |a| ident_name(&a.name));
    let mut fields = Scope::table(&label, schema.columns().into_iter()).fields;
    if let Some(alias) = alias {
        rename(alias, &mut fields)?;
    }
    Ok((Logical::Scan { table, width: fields.len() }, fields))
}

fn rename(alias: &sqlparser::ast::TableAlias, fields: &mut [Field]) -> Result<(), SqlError> {
    if alias.at.is_some() || alias.columns.iter().any(|c| c.data_type.is_some()) {
        return Err(unsupported("typed column aliases"));
    }
    if alias.columns.len() > fields.len() {
        return Err(SqlError::Syntax("Too many column aliases".into()));
    }
    for (field, alias) in fields.iter_mut().zip(&alias.columns) {
        field.name = ident_name(&alias.name);
    }
    Ok(())
}

fn join(left: Logical, right: Logical, kind: JoinKind, on: LExpr) -> Logical {
    Logical::Join { left: Box::new(left), right: Box::new(right), kind, on }
}

/// A comma separates namespaces for ON, but the enclosing WHERE sees them all.
pub(super) fn bind<'a>(
    from: &[TableWithJoins],
    lookup: Lookup<'a>,
    outer: Option<&'a Scope<'a>>,
) -> Result<(Logical, Scope<'a>), SqlError> {
    let mut all = Scope { lookup: Some(lookup), outer, ..Scope::default() };
    let mut input = None;
    for TableWithJoins { relation, joins } in from {
        let (mut left, fields) = scan(relation, lookup, from.len() > 1 || !joins.is_empty(), None)?;
        let mut local = Scope { fields, lookup: Some(lookup), outer };
        for clause in joins {
            if clause.global {
                return Err(unsupported("GLOBAL JOIN"));
            }
            let (right, fields) = scan(&clause.relation, lookup, true, Some(&local))?;
            local.append(fields)?;
            let (kind, constraint) = match &clause.join_operator {
                JoinOperator::Inner(c)
                | JoinOperator::Join(c)
                | JoinOperator::CrossJoin(c @ JoinConstraint::None) => (JoinKind::Inner, c),
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => (JoinKind::Left, c),
                JoinOperator::Right(c) | JoinOperator::RightOuter(c) => (JoinKind::Right, c),
                JoinOperator::FullOuter(c) => (JoinKind::Full, c),
                _ => return Err(unsupported("this join type")),
            };
            let on = match constraint {
                JoinConstraint::On(expr) => {
                    let pred = Exprs::row(&local, "JOIN ON").bind(expr)?;
                    boolean("JOIN ON", &pred)?;
                    pred
                }
                JoinConstraint::None
                    if matches!(clause.join_operator, JoinOperator::CrossJoin(_)) =>
                {
                    LExpr::Lit(Literal::Bool(true))
                }
                JoinConstraint::None => {
                    return Err(SqlError::Syntax("JOIN requires a condition".into()));
                }
                _ => return Err(unsupported("USING or NATURAL JOIN")),
            };
            let kind = if matches!(clause.relation, TableFactor::Derived { lateral: true, .. }) {
                match kind {
                    JoinKind::Inner => JoinKind::Apply,
                    JoinKind::Left => JoinKind::OuterApply,
                    _ => return Err(unsupported("right or full LATERAL join")),
                }
            } else {
                kind
            };
            left = join(left, right, kind, on);
        }
        all.append(local.fields)?;
        input = Some(match input {
            Some(previous) => {
                join(previous, left, JoinKind::Inner, LExpr::Lit(Literal::Bool(true)))
            }
            None => left,
        });
    }
    Ok((input.unwrap_or(Logical::Unit), all))
}
