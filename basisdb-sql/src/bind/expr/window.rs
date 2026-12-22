//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Window arguments and order keys bind against input rows. The final
//! projection reads the additional slots that the window operator produces.

use super::Exprs;
use crate::bind::query::order_terms;
use crate::error::{SqlError, unsupported};
use crate::logical::{Element, LAgg, LExpr, LType, Literal, OrderTerm, Window, WindowFunction};
use sqlparser::ast::FunctionArgExpr::Expr as Arg;
use sqlparser::ast::{FunctionArgExpr, FunctionArgumentClause, OrderByExpr, WindowType};

impl Exprs<'_> {
    fn ordering(&self, items: &[OrderByExpr]) -> Result<Vec<OrderTerm>, SqlError> {
        let mut binder = Self::row(self.columns, "ORDER BY");
        order_terms(items)?
            .into_iter()
            .map(|item| {
                Ok(OrderTerm {
                    expr: binder.bind(item.expr)?,
                    desc: item.desc,
                    nulls_first: item.nulls_first,
                })
            })
            .collect()
    }

    pub(super) fn window(
        &mut self,
        name: &str,
        args: &[&FunctionArgExpr],
        over: &WindowType,
    ) -> Result<LExpr, SqlError> {
        let WindowType::WindowSpec(spec) = over else { return Err(unsupported("named windows")) };
        if spec.window_name.is_some() || spec.window_frame.is_some() {
            return Err(unsupported("this window frame"));
        }
        let mut input = Self::row(self.columns, "window input");
        let partition =
            spec.partition_by.iter().map(|arg| input.bind(arg)).collect::<Result<_, _>>()?;
        let order = self.ordering(&spec.order_by)?;
        let function = match (name, args) {
            ("row_number", []) => WindowFunction::RowNumber,
            ("lag" | "lead", [Arg(value), rest @ ..]) if rest.len() <= 2 => {
                let value = Box::new(input.bind(value)?);
                let offset = match rest.first() {
                    None => 1,
                    Some(Arg(expr)) => match input.bind(expr)? {
                        LExpr::Lit(Literal::Int(n)) if i32::try_from(n).is_ok() => n,
                        _ => return Err(unsupported("non-constant window offset")),
                    },
                    _ => return Err(unsupported("window offset")),
                };
                let default = match rest.get(1) {
                    Some(Arg(e)) => {
                        let default = input.bind_as(e, value.ty())?;
                        if !matches!(default.ty(), LType::Unknown) && default.ty() != value.ty() {
                            return Err(unsupported("incompatible window default"));
                        }
                        Some(Box::new(default))
                    }
                    None => None,
                    _ => return Err(unsupported("window default")),
                };
                let distance = if name == "lag" { -offset } else { offset };
                WindowFunction::Offset { value, distance, default }
            }
            _ => return Err(unsupported("window functions")),
        };
        let windows =
            self.windows.as_deref_mut().ok_or_else(|| unsupported("window outside projection"))?;
        let index = self.columns.fields.len() + windows.len();
        let ty = function.ty();
        windows.push(Window { partition, order, function });
        Ok(LExpr::Column { index, ty })
    }

    pub(super) fn array_agg(
        &mut self,
        args: &[&FunctionArgExpr],
        clauses: &[FunctionArgumentClause],
    ) -> Result<LExpr, SqlError> {
        let [Arg(e)] = args else { return Err(unsupported("array_agg arguments")) };
        let columns = self.columns;
        let _input = columns.references.enter();
        let value = Self::row(self.columns, "array_agg").bind(e)?;
        let element = match value.ty() {
            LType::Int => Element::Int8,
            LType::Int4 => Element::Int4,
            LType::Oid => Element::Oid,
            LType::Int2 => Element::Int2,
            LType::Bool => Element::Bool,
            LType::Text => Element::Text,
            ty => return Err(unsupported(format!("array_agg({ty})"))),
        };
        let order = match clauses {
            [] => vec![],
            [FunctionArgumentClause::OrderBy(items)] => self.ordering(items)?,
            _ => return Err(unsupported("array_agg options")),
        };
        self.aggregate(LAgg::Array { value, element, order })
    }
}
