//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Resolve SQL calls at the boundary between scalar, aggregate and window contexts.

use super::{Exprs, boolean, cmp, coerce, is_numeric, unify};
use crate::bind::{object_name, reject};
use crate::error::{SqlError, unsupported};
use crate::logical::{CmpOp, LAgg, LExpr, LType, Literal};
use sqlparser::ast::{
    DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments,
};

impl Exprs<'_> {
    fn routine(
        &mut self,
        name: &str,
        args: &[&FunctionArgExpr],
    ) -> Result<Option<LExpr>, SqlError> {
        let function = if name == "format" && !args.is_empty() {
            crate::logical::Function::Format
        } else if let Some(program) = crate::routine::lookup(name, args.len())? {
            crate::logical::Function::Routine(program)
        } else {
            return Ok(None);
        };
        let mut inputs = Vec::with_capacity(args.len());
        for (index, arg) in args.iter().enumerate() {
            let FunctionArgExpr::Expr(expr) = arg else {
                return Err(unsupported("a routine argument wildcard"));
            };
            let value = if index > 0 && matches!(function, crate::logical::Function::Format) {
                self.bind(expr)?
            } else {
                let value = self.bind_as(expr, LType::Text)?;
                if !matches!(value.ty(), LType::Text | LType::Unknown) {
                    return Err(unsupported("a non-text routine argument"));
                }
                value
            };
            inputs.push(value);
        }
        Ok(Some(LExpr::Call { function, args: inputs }))
    }

    pub(super) fn function(&mut self, func: &Function) -> Result<LExpr, SqlError> {
        let Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            within_group,
            filter,
            null_treatment,
            over,
        } = func;
        reject(&[
            (*uses_odbc_syntax, "ODBC function syntax"),
            (!matches!(parameters, FunctionArguments::None), "parametric functions"),
            (!within_group.is_empty(), "WITHIN GROUP"),
            (filter.is_some(), "FILTER"),
            (null_treatment.is_some(), "IGNORE NULLS and RESPECT NULLS"),
        ])?;
        if matches!(args, FunctionArguments::None) && object_name(name)? == "current_date" {
            return Ok(LExpr::Typed {
                value: Literal::Int(crate::settings::current().today()?),
                ty: LType::Date,
            });
        }
        let FunctionArguments::List(FunctionArgumentList { duplicate_treatment, args, clauses }) =
            args
        else {
            return Err(unsupported(format!("the function call {func}")));
        };
        if over.is_none()
            && duplicate_treatment.is_none()
            && clauses.is_empty()
            && object_name(name).as_deref() == Ok("make_interval")
        {
            return self.make_interval(args);
        }
        let args = args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(arg) => Ok(arg),
                _ => Err(unsupported("named function arguments")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let distinct = matches!(duplicate_treatment, Some(DuplicateTreatment::Distinct));
        let name = crate::catalog::pg::name(name)
            .ok_or_else(|| unsupported(format!("function {name}")))?;
        if let Some(window) = over {
            if duplicate_treatment.is_some() || !clauses.is_empty() {
                return Err(unsupported("window function options"));
            }
            return self.window(&name, &args, window);
        }
        if name == "array_agg" && duplicate_treatment.is_none() {
            return self.array_agg(&args, clauses);
        }
        if !clauses.is_empty() {
            return Err(unsupported(format!("the function call {func}")));
        }
        if duplicate_treatment.is_none() {
            if let Some(call) = self.pg_function(&name, &args)? {
                return Ok(call);
            }
            if let Some(call) = self.builtin(&name, &args)? {
                return Ok(call);
            }
            if (func.name.0.len() == 1 || name == "format")
                && let Some(call) = self.routine(&name, &args)?
            {
                return Ok(call);
            }
            if let Some(call) = self.special(&name, &args)? {
                return Ok(call);
            }
        }
        self.group_function(func, &name, distinct, &args)
    }

    fn special(
        &mut self,
        name: &str,
        args: &[&FunctionArgExpr],
    ) -> Result<Option<LExpr>, SqlError> {
        match (name, args) {
            ("booleq" | "boolne", [FunctionArgExpr::Expr(a), FunctionArgExpr::Expr(b)]) => {
                let lhs = self.bind_as(a, LType::Bool)?;
                let rhs = self.bind_as(b, LType::Bool)?;
                boolean("boolean comparison", &lhs)?;
                boolean("boolean comparison", &rhs)?;
                cmp(if name == "booleq" { CmpOp::Eq } else { CmpOp::Ne }, lhs, rhs).map(Some)
            }
            ("pg_input_is_valid", [FunctionArgExpr::Expr(text), FunctionArgExpr::Expr(target)]) => {
                let ty = crate::input::named(crate::input::string(target)?)?;
                let e = self.bind_as(text, LType::Text)?;
                if !matches!(e.ty(), LType::Text | LType::Unknown) {
                    return Err(unsupported("non-text validation input"));
                }
                Ok(Some(LExpr::InputValid { expr: Box::new(e), target: ty }))
            }
            ("date_part", [FunctionArgExpr::Expr(unit), FunctionArgExpr::Expr(e)]) => {
                let unit = crate::input::string(unit)?.to_owned();
                let expr = self.bind(e)?;
                if !matches!(
                    expr.ty().base(),
                    LType::Interval
                        | LType::Time(_)
                        | LType::Timetz(_)
                        | LType::Date
                        | LType::Timestamp
                        | LType::Timestamptz
                ) {
                    return Err(unsupported(format!("date_part over {}", expr.ty())));
                }
                Ok(Some(LExpr::DatePart { expr: Box::new(expr), unit, ty: LType::Double }))
            }
            ("abs", [FunctionArgExpr::Expr(arg)]) => super::absolute(self.bind(arg)?).map(Some),
            ("now", []) => Ok(Some(LExpr::Lit(Literal::Timestamp(crate::bind::START.get())))),
            ("coalesce", items) if !items.is_empty() => {
                let mut ty = LType::Unknown;
                let mut bound = Vec::with_capacity(items.len());
                for arg in items {
                    let FunctionArgExpr::Expr(expr) = arg else {
                        return Err(unsupported("COALESCE with wildcard"));
                    };
                    let value = self.bind(expr)?;
                    ty = unify("COALESCE", ty, value.ty())?;
                    bound.push(value);
                }
                for item in &mut bound {
                    coerce(item, ty);
                }
                Ok(Some(LExpr::Coalesce { items: bound, ty }))
            }
            _ => Ok(None),
        }
    }

    fn group_function(
        &mut self,
        func: &Function,
        name: &str,
        distinct: bool,
        args: &[&FunctionArgExpr],
    ) -> Result<LExpr, SqlError> {
        let columns = self.columns;
        let _input = columns.references.enter();
        let arg = |e: &Expr| Exprs::row(columns, "aggregate function arguments").bind(e);
        let agg = match (name, distinct, args) {
            (
                "string_agg",
                false,
                [FunctionArgExpr::Expr(value), FunctionArgExpr::Expr(separator)],
            ) => {
                let value = arg(value)?;
                if !matches!(value.ty(), LType::Text | LType::Unknown) {
                    return Err(unsupported("string_agg over non-text"));
                }
                LAgg::StringAgg(value, crate::input::string(separator)?.into())
            }
            ("count", false, [FunctionArgExpr::Wildcard]) => LAgg::CountStar,
            ("count", _, [FunctionArgExpr::Expr(e)]) => LAgg::Count(arg(e)?),
            ("avg", _, [FunctionArgExpr::Expr(e)]) => match arg(e)? {
                e if e.ty().is_integer() || e.ty().is_float() || e.ty() == LType::Interval => {
                    LAgg::Avg(e)
                }
                e => return Err(unsupported(format!("avg({})", e.ty()))),
            },
            ("sum", _, [FunctionArgExpr::Expr(e)]) => match arg(e)? {
                e if e.ty().is_integer() || e.ty().is_float() || e.ty() == LType::Interval => {
                    LAgg::Sum(e)
                }
                e => return Err(unsupported(format!("sum({})", e.ty()))),
            },
            ("min", _, [FunctionArgExpr::Expr(e)]) => LAgg::Min(arg(e)?),
            ("max", _, [FunctionArgExpr::Expr(e)]) => LAgg::Max(arg(e)?),
            ("to_timestamp", false, [FunctionArgExpr::Expr(e)]) => {
                return match self.bind(e)? {
                    e if is_numeric(e.ty()) => Ok(LExpr::ToTimestamp(Box::new(e))),
                    e => Err(unsupported(format!("to_timestamp({})", e.ty()))),
                };
            }
            _ => return Err(unsupported(format!("the function call {func}"))),
        };
        // Duplicate inputs cannot change an extremum.
        if distinct && !matches!(agg, LAgg::Min(_) | LAgg::Max(_)) {
            return self.aggregate(LAgg::Distinct(Box::new(agg)));
        }
        self.aggregate(agg)
    }
}
