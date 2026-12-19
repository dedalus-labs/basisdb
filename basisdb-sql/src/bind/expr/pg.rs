//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Bind catalog scalars by name and type, independent of the client.
use super::Exprs;
use crate::catalog::pg::{self, Builtin};
use crate::error::{SqlError, unsupported};
use crate::logical::{Element, Function, LExpr, LType, Literal};
use sqlparser::ast::{AccessExpr, ArrayElemTypeDef, FunctionArguments, Subscript};
use sqlparser::ast::{BinaryOperator, DataType, Expr, FunctionArgExpr};

fn call(op: Builtin, args: Vec<LExpr>) -> LExpr {
    LExpr::Call { function: Function::Catalog(op), args }
}

impl Exprs<'_> {
    pub(in crate::bind) fn pg_function(
        &mut self,
        name: &str,
        args: &[&FunctionArgExpr],
    ) -> Result<Option<LExpr>, SqlError> {
        if let (
            "array_to_string",
            [FunctionArgExpr::Expr(Expr::Function(array)), FunctionArgExpr::Expr(separator)],
        ) = (name, args)
            && pg::name(&array.name).as_deref() == Some("array")
            && let FunctionArguments::Subquery(query) = &array.args
        {
            let input = self.columns.subquery(query)?;
            if input.width() != 1 {
                return Err(unsupported("array subquery width"));
            }
            return Ok(Some(call(
                Builtin::JoinArray(input),
                vec![self.bind_as(separator, LType::Text)?],
            )));
        }
        if name == "current_setting"
            && let [FunctionArgExpr::Expr(key)] = args
            && crate::input::string(key).is_ok_and(|s| s.eq_ignore_ascii_case("timezone"))
        {
            return Ok(None);
        }
        if let ("unnest", [FunctionArgExpr::Expr(expr)]) = (name, args) {
            let input = self.bind(expr)?;
            return Ok(Some(unnest(input)?));
        }
        if let ("array_remove", [FunctionArgExpr::Expr(list), FunctionArgExpr::Expr(key)]) =
            (name, args)
        {
            let list = self.bind(list)?;
            let LType::Array(element) = list.ty() else {
                return Err(unsupported("array_remove without array"));
            };
            let value = super::input::implicit(
                self.bind_as(key, element.scalar())?,
                element.scalar(),
                key,
            )?;
            if value.ty() != element.scalar() && value.ty() != LType::Unknown {
                return Err(unsupported("array_remove with incompatible element"));
            }
            return Ok(Some(call(Builtin::Remove(element), vec![list, value])));
        }
        let op = match (name, args.len()) {
            ("pg_encoding_to_char", 1) => Builtin::Encoding,
            ("shobj_description", 2) => Builtin::SharedDescription,
            ("current_database", 0) => Builtin::Database,
            ("acldefault", 2) => Builtin::AclDefault,
            ("quote_ident", 1) => Builtin::QuoteIdent,
            ("quote_literal", 1) => Builtin::QuoteLiteral,
            ("substr", 2 | 3) => Builtin::Substr,
            ("pg_get_triggerdef", 1 | 2) => Builtin::Trigger,
            ("set_config", 3) => Builtin::SetConfig,
            ("current_setting", 1 | 2) => Builtin::GetConfig,
            ("current_schemas", 1) => Builtin::Schemas,
            ("pg_is_in_recovery", 0) => Builtin::InRecovery,
            ("pg_partition_ancestors", 1) => Builtin::Ancestors,
            ("pg_partition_root", 1) => Builtin::Root,
            ("pg_relation_is_publishable", 1) => Builtin::Publishable,
            ("pg_get_statisticsobjdef_columns", 1) => Builtin::Statistics,
            ("array_upper", 2) => Builtin::Upper,
            ("generate_series", 2..=4) => return self.series(args).map(Some),
            ("pg_table_is_visible", 1) => Builtin::Visible,
            ("format_type", 2) => Builtin::FormatType,
            ("pg_get_expr", 2 | 3) => Builtin::GetExpr,
            ("pg_get_viewdef", 1 | 2) => Builtin::GetView,
            ("pg_get_indexdef", 1 | 3) => Builtin::GetIndex,
            ("pg_get_constraintdef", 1 | 2) => Builtin::GetConstraint,
            ("pg_get_userbyid", 1) => Builtin::User,
            _ => return Ok(None),
        };
        let args: Vec<LExpr> = args
            .iter()
            .map(|arg| match arg {
                FunctionArgExpr::Expr(e) => self.bind(e),
                _ => Err(unsupported("catalog function with star")),
            })
            .collect::<Result<_, _>>()?;
        Ok(Some(call(op, args)))
    }

    fn series(&mut self, args: &[&FunctionArgExpr]) -> Result<LExpr, SqlError> {
        let args = args
            .iter()
            .map(|arg| match arg {
                FunctionArgExpr::Expr(e) => self.bind(e),
                _ => Err(unsupported("series arguments")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let types: Vec<_> = args.iter().map(|arg| arg.ty().base()).collect();
        let ty = match types.as_slice() {
            [start, stop, LType::Interval]
                if start == stop && matches!(start, LType::Timestamp | LType::Timestamptz) =>
            {
                *start
            }
            [LType::Timestamptz, LType::Timestamptz, LType::Interval, LType::Text] => {
                LType::Timestamptz
            }
            items
                if items.len() <= 3
                    && items.iter().all(|ty| ty.is_integer() || *ty == LType::Unknown) =>
            {
                if items.contains(&LType::Int) { LType::Int } else { LType::Int4 }
            }
            _ => return Err(unsupported("series argument types")),
        };
        Ok(call(Builtin::Series(ty), args))
    }

    pub(super) fn pg_operator(
        &mut self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
    ) -> Result<Option<LExpr>, SqlError> {
        let op = match op {
            BinaryOperator::PGRegexMatch => "~",
            BinaryOperator::PGRegexNotMatch => "!~",
            BinaryOperator::PGCustomBinaryOperator(parts) => match parts.as_slice() {
                [s, op] if s.eq_ignore_ascii_case("pg_catalog") => op,
                _ => return Ok(None),
            },
            _ => return Ok(None),
        };
        if op == "=" {
            return self.binary(left, &BinaryOperator::Eq, right).map(Some);
        }
        if !matches!(op, "~" | "!~") {
            return Ok(None);
        }
        let expr = call(
            Builtin::Regex,
            vec![self.bind_as(left, LType::Text)?, self.bind_as(right, LType::Text)?],
        );
        Ok(Some(if op == "!~" { LExpr::Not(Box::new(expr)) } else { expr }))
    }

    pub(super) fn array_index(
        &mut self,
        base: &Expr,
        chain: &[AccessExpr],
    ) -> Result<LExpr, SqlError> {
        let [AccessExpr::Subscript(Subscript::Index { index })] = chain else {
            return Err(unsupported("multi-dimensional array access"));
        };
        let base = self.bind(base)?;
        let op = if base.ty() == LType::Text { Builtin::NameByte } else { Builtin::At };
        Ok(call(op, vec![base, self.bind_as(index, LType::Int4)?]))
    }

    pub(super) fn any_eq(&mut self, left: &Expr, right: &Expr) -> Result<LExpr, SqlError> {
        if let Expr::Array(array) = right {
            return self.in_list(left, &array.elem);
        }
        Ok(call(Builtin::AnyEq, vec![self.bind(left)?, self.bind(right)?]))
    }

    fn relation_id(&mut self, expr: &Expr) -> Result<LExpr, SqlError> {
        let value = self.bind(expr)?;
        let input = if value.ty().is_integer() {
            LExpr::Cast { expr: Box::new(value), ty: LType::Oid }
        } else {
            value
        };
        Ok(call(Builtin::Relation, vec![input]))
    }

    pub(super) fn pg_cast(
        &mut self,
        expr: &Expr,
        data: &DataType,
    ) -> Result<Option<LExpr>, SqlError> {
        if let DataType::Array(ArrayElemTypeDef::SquareBracket(element, None)) = data
            && let DataType::Custom(name, mods) = element.as_ref()
            && mods.is_empty()
            && pg::name(name).as_deref() == Some("oid")
        {
            return array_input(crate::input::string(expr)?, Element::Oid).map(Some);
        }
        if let DataType::Array(ArrayElemTypeDef::SquareBracket(element, None)) = data
            && let DataType::Custom(name, mods) = element.as_ref()
            && mods.is_empty()
            && pg::name(name).as_deref() == Some("int2")
        {
            return Ok(Some(call(Builtin::IntArray, vec![self.bind(expr)?])));
        }
        if matches!(data, DataType::Regclass) {
            return self.relation_id(expr).map(Some);
        }
        let DataType::Custom(name, mods) = data else { return Ok(None) };
        if !mods.is_empty() {
            return Ok(None);
        }
        let op = match pg::name(name).as_deref() {
            Some("char") if name.to_string().contains('"') => {
                let s = crate::input::string(expr)?;
                if !s.is_ascii() || s.len() > 1 {
                    return Err(unsupported("wide catalog character"));
                }
                return Ok(Some(LExpr::Typed { value: Literal::Text(s.into()), ty: LType::Text }));
            }
            Some("int2") => return self.cast(expr, &DataType::Int2(None)).map(Some),
            Some("int4") => return self.cast(expr, &DataType::Int4(None)).map(Some),
            Some("int8") => return self.cast(expr, &DataType::Int8(None)).map(Some),
            Some("regproc") => Builtin::Procedure,
            Some("regclass") => return self.relation_id(expr).map(Some),
            Some("regnamespace") => {
                let arg = self.bind(expr)?;
                let op = if arg.ty() == LType::Text {
                    Builtin::NamespaceOid
                } else {
                    Builtin::Namespace
                };
                return Ok(Some(call(op, vec![arg])));
            }
            Some("regtype") => Builtin::Type,
            Some("text") => return self.cast(expr, &DataType::Text).map(Some),
            _ => return Ok(None),
        };
        Ok(Some(call(op, vec![self.bind(expr)?])))
    }
}

pub(in crate::bind) fn unnest(input: LExpr) -> Result<LExpr, SqlError> {
    let LType::Array(element) = input.ty() else {
        return Err(unsupported("unnest on non-array"));
    };
    Ok(call(Builtin::Unnest(element), vec![input]))
}
impl Exprs<'_> {
    pub(super) fn array(&mut self, items: &[Expr]) -> Result<LExpr, SqlError> {
        let values = items.iter().map(|e| self.bind(e)).collect::<Result<Vec<_>, _>>()?;
        let mut ty = LType::Unknown;
        for item in &values {
            ty = super::unify("array", ty, item.ty())?;
        }
        let element = match ty {
            LType::Oid => Element::Oid,
            LType::Int => Element::Int8,
            LType::Int4 => Element::Int4,
            LType::Int2 => Element::Int2,
            LType::Text | LType::Unknown => Element::Text,
            LType::Bool => Element::Bool,
            _ => return Err(unsupported(format!("array of {ty}"))),
        };
        Ok(call(Builtin::Array(element), values))
    }
}

/// The numeric catalog vectors use the plain one-dimensional array
/// syntax. A quoted element must go through a full array parser.
pub(super) fn array_input(text: &str, element: Element) -> Result<LExpr, SqlError> {
    let body = text
        .trim()
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| unsupported("array syntax"))?;
    let mut items = Vec::new();
    if !body.is_empty() {
        if body.contains(['"', '\\', '{', '}']) {
            return Err(unsupported("quoted or nested array input"));
        }
        for part in body.split(',') {
            let item = if part.trim().eq_ignore_ascii_case("null") {
                LExpr::Typed { value: Literal::Null, ty: element.scalar() }
            } else {
                crate::input::constant(part.trim(), element.scalar())?
            };
            items.push(item);
        }
    }
    Ok(call(Builtin::Array(element), items))
}
