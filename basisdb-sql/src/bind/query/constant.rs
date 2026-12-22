//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Which work can a SQL NULL eliminate? PostgreSQL simplifies constant
//! operands before exploiting strictness. In particular (x / 0) * NULL
//! never needs x, but (1 / 0) * NULL still has a constant error.
//! Run only after binding and grouping have checked every reference.

use crate::logical::{CmpOp, Function, LAgg, LExpr, LType, Literal, Logical};
use crate::rows;
use basisdb_mvcc::Value;
use std::convert::Infallible;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Input {
    Constant,
    Row,
    /// An independent error or a call whose volatility is unknown.
    Preserve,
}

fn null(ty: LType) -> LExpr {
    LExpr::Typed { value: Literal::Null, ty }
}

fn is_null(expr: &LExpr) -> bool {
    matches!(expr, LExpr::Lit(Literal::Null) | LExpr::Typed { value: Literal::Null, .. })
}

fn null_result(expr: &LExpr) -> bool {
    match expr {
        LExpr::Arith { left, right, .. } | LExpr::Cmp { left, right, .. } => {
            is_null(left) || is_null(right)
        }
        LExpr::Call { function: Function::NullIf(_), args } => args.first().is_some_and(is_null),
        LExpr::In(probe, list) => !list.is_empty() && is_null(probe),
        LExpr::Between { expr, low, high } => is_null(expr) || (is_null(low) && is_null(high)),
        _ => false,
    }
}

fn immutable(expr: &LExpr) -> bool {
    match expr {
        LExpr::Cast { ty, expr } => {
            !ty.is_calendar() && !expr.ty().is_calendar() && !matches!(ty, LType::Timetz(_))
        }
        LExpr::Arith { ty, .. } => ty.is_integer() || ty.is_float() || *ty == LType::Numeric,
        LExpr::Call { function: Function::NullIf(_), .. }
        | LExpr::Between { .. }
        | LExpr::Cmp { .. }
        | LExpr::CastInt(_)
        | LExpr::Neg(_)
        | LExpr::Abs(_)
        | LExpr::Coalesce { .. }
        | LExpr::Case { .. }
        | LExpr::Not(_)
        | LExpr::IsNull { .. }
        | LExpr::In(..)
        | LExpr::And(_)
        | LExpr::Or(_) => true,
        _ => false,
    }
}

/// A failed evaluation stays in the IR. Its caller may be an unselected
/// CASE arm, or it may need to raise the original error at execution.
fn closed(expr: LExpr) -> (LExpr, Input) {
    let ty = expr.ty();
    let value = match rows::eval(&expr, &[]) {
        Ok(Value::Null) => Literal::Null,
        Ok(Value::Bool(b)) => Literal::Bool(b),
        Ok(Value::Int(n)) if ty.is_integer() => Literal::Int(n),
        Ok(Value::Float(n)) if ty.is_float() => Literal::Float(n),
        Ok(Value::Str(s)) if ty == LType::Numeric => Literal::Decimal(s),
        _ => return (expr, Input::Preserve),
    };
    (LExpr::Typed { value, ty }, Input::Constant)
}

#[derive(Default)]
struct Scope {
    keys: usize,
    slots: Vec<Input>,
}

impl Scope {
    fn reduce(&self, expr: LExpr) -> (LExpr, Input) {
        match expr {
            LExpr::Typed { .. } | LExpr::Lit(_) => return (expr, Input::Constant),
            LExpr::Column { index, .. } => {
                let input = index
                    .checked_sub(self.keys)
                    .and_then(|i| self.slots.get(i))
                    .copied()
                    .unwrap_or(Input::Row);
                return (expr, input);
            }
            _ if !immutable(&expr) => return (expr, Input::Preserve),
            _ => {}
        }
        let mut input = Input::Constant;
        let Ok(expr) = expr.try_map_children::<Infallible>(|child| {
            let (child, state) = self.reduce(child);
            input = input.max(state);
            Ok(child)
        });
        match expr {
            LExpr::Coalesce { items, ty } => {
                for item in &items {
                    if is_null(item) {
                        continue;
                    }
                    if literal(item) {
                        return branch(item.clone(), ty, Input::Constant);
                    }
                    break;
                }
                (LExpr::Coalesce { items, ty }, input)
            }
            LExpr::Case { operand, arms, otherwise, ty } => {
                selected(operand, arms, otherwise, ty, input)
            }
            _ if input == Input::Constant => closed(expr),
            _ if input == Input::Row && null_result(&expr) => (null(expr.ty()), Input::Constant),
            _ => (expr, input),
        }
    }

    fn filter(&self, pred: LExpr, guard: Option<LExpr>) -> LExpr {
        let (expr, input) = self.reduce(pred);
        if input == Input::Preserve {
            return expr;
        }
        let pred = qualification(expr, true);
        match guard {
            Some(guard) => LExpr::And(vec![guard, pred]),
            None => pred,
        }
    }
}

fn literal(expr: &LExpr) -> bool {
    matches!(expr, LExpr::Lit(_) | LExpr::Typed { .. })
}

/// Only discard arms whose conditions are known before examining a row.
/// Compare literal operands using SQL equality, including numeric coercion.
fn selected(
    operand: Option<Box<LExpr>>,
    arms: Vec<(LExpr, LExpr)>,
    otherwise: Option<Box<LExpr>>,
    ty: LType,
    input: Input,
) -> (LExpr, Input) {
    if operand.as_deref().is_some_and(|e| !literal(e)) {
        return (LExpr::Case { operand, arms, otherwise, ty }, input);
    }
    for (when, then) in &arms {
        if is_null(when) || operand.as_deref().is_some_and(is_null) {
            continue;
        }
        if !literal(when) {
            return (LExpr::Case { operand, arms, otherwise, ty }, input);
        }
        let test = match &operand {
            None => when.clone(),
            Some(base) => {
                LExpr::Cmp { op: CmpOp::Eq, left: base.clone(), right: Box::new(when.clone()) }
            }
        };
        match rows::eval(&test, &[]) {
            Ok(Value::Bool(true)) => return branch(then.clone(), ty, input),
            Ok(Value::Bool(false) | Value::Null) => {}
            _ => return (LExpr::Case { operand, arms, otherwise, ty }, Input::Preserve),
        }
    }
    branch(otherwise.map_or_else(|| null(ty), |e| *e), ty, input)
}

fn branch(value: LExpr, ty: LType, input: Input) -> (LExpr, Input) {
    if is_null(&value) {
        return (null(ty), Input::Constant);
    }
    let state = if literal(&value) { Input::Constant } else { input };
    if value.ty() == ty {
        return (value, state);
    }
    let cast = LExpr::Cast { expr: Box::new(value), ty };
    if state == Input::Constant { closed(cast) } else { (cast, state) }
}

/// A filter keeps only TRUE. Push negation into strict comparisons so a
/// NULL boundary never demands the opposite side of an impossible range.
/// This reduction is not valid when projecting a nullable boolean.
fn qualification(expr: LExpr, truth: bool) -> LExpr {
    match expr {
        e if is_null(&e) => boolean(false),
        LExpr::Lit(Literal::Bool(b)) | LExpr::Typed { value: Literal::Bool(b), .. } => {
            boolean(b == truth)
        }
        LExpr::Not(inner) => qualification(*inner, !truth),
        LExpr::And(items) => predicates(items, truth, truth),
        LExpr::Or(items) => predicates(items, truth, !truth),
        LExpr::IsNull { expr, negated } => LExpr::IsNull { expr, negated: negated == truth },
        LExpr::Between { expr, low, high } if !truth => {
            let mut items = Vec::with_capacity(2);
            for (op, bound) in [(CmpOp::Lt, low), (CmpOp::Gt, high)] {
                if !is_null(&bound) {
                    items.push(LExpr::Cmp { op, left: expr.clone(), right: bound });
                }
            }
            predicates(items, true, false)
        }
        LExpr::Between { low, high, .. } if is_null(&low) || is_null(&high) => boolean(false),
        // A NULL in a NOT IN list makes FALSE impossible. Check literal
        // members first, retaining evaluation of the probe itself.
        LExpr::In(probe, mut list) if !truth && list.iter().any(is_null) => {
            list.retain(literal);
            LExpr::Not(Box::new(LExpr::In(probe, list)))
        }
        e if truth => e,
        e => LExpr::Not(Box::new(e)),
    }
}

fn boolean(value: bool) -> LExpr {
    LExpr::Lit(Literal::Bool(value))
}

fn predicates(items: Vec<LExpr>, truth: bool, and: bool) -> LExpr {
    let mut result = Vec::new();
    for item in items {
        match qualification(item, truth) {
            LExpr::Lit(Literal::Bool(value)) if value != and => return boolean(value),
            LExpr::Lit(Literal::Bool(_)) => {}
            term => result.push(term),
        }
    }
    if result.len() <= 1 {
        return result.pop().unwrap_or_else(|| boolean(and));
    }
    if and {
        // Like PostgreSQL's order_qual_clauses, prefer inexpensive guards.
        // Only immutable, independently error-free terms reach this point.
        result.sort_by_key(cost);
        LExpr::And(result)
    } else {
        LExpr::Or(result)
    }
}

fn cost(expr: &LExpr) -> usize {
    match expr {
        LExpr::Arith { left, right, .. } | LExpr::Cmp { left, right, .. } => {
            1 + cost(left) + cost(right)
        }
        LExpr::Neg(e) | LExpr::Abs(e) | LExpr::CastInt(e) => 1 + cost(e),
        LExpr::Cast { expr, .. } => 1 + cost(expr),
        LExpr::Not(e) | LExpr::IsNull { expr: e, .. } => cost(e),
        LExpr::Between { expr, low, high } => 2 + cost(expr) + cost(low) + cost(high),
        LExpr::And(items) | LExpr::Or(items) => items.iter().map(cost).sum(),
        LExpr::Lit(_) | LExpr::Typed { .. } | LExpr::Column { .. } => 0,
        _ => 1,
    }
}

pub(super) struct Source {
    pub(super) plan: Logical,
    pub(super) selection: Option<LExpr>,
}

impl Source {
    pub(super) fn restrict(self, guard: Option<LExpr>) -> Logical {
        let Some(pred) = self.selection else { return self.plan };
        let pred = Scope::default().filter(pred, guard);
        Logical::Filter { input: Box::new(self.plan), pred }
    }
}

pub(super) fn project(expr: LExpr) -> LExpr {
    Scope::default().reduce(expr).0
}

/// Mark aggregate arguments with constant faults before pruning the parent
/// expression. Pruning a dead CASE arm can still remove the whole aggregate.
fn argument(agg: &mut LAgg) -> Input {
    let expr = match agg {
        LAgg::Distinct(inner) => return argument(inner),
        LAgg::CountStar => return Input::Row,
        LAgg::Array { .. } => return Input::Preserve,
        LAgg::Count(e)
        | LAgg::Sum(e)
        | LAgg::Min(e)
        | LAgg::Max(e)
        | LAgg::Avg(e)
        | LAgg::StringAgg(e, _) => e,
    };
    let (reduced, input) = Scope::default().reduce(std::mem::replace(expr, null(LType::Unknown)));
    *expr = reduced;
    input.max(Input::Row)
}

/// Stop evaluating aggregates that no surviving expression reads. The
/// aggregate operator stays in place even when all slots disappear, because
/// global aggregation still returns exactly one row on an empty input.
#[derive(Default)]
struct Slots {
    keys: usize,
    original: Vec<LAgg>,
    indices: Vec<Option<usize>>,
    live: Vec<LAgg>,
}

impl Slots {
    fn remap(&mut self, expr: LExpr) -> LExpr {
        if let LExpr::Column { index, ty } = expr {
            let Some(i) = index.checked_sub(self.keys) else { return expr };
            let index = *self.indices[i].get_or_insert_with(|| {
                let slot = self.keys + self.live.len();
                self.live.push(self.original[i].clone());
                slot
            });
            return LExpr::Column { index, ty };
        }
        let Ok(mapped) = expr.try_map_children::<Infallible>(|e| Ok(self.remap(e)));
        mapped
    }
}

pub(super) fn grouped(
    source: Source,
    group: Vec<LExpr>,
    mut aggs: Vec<LAgg>,
    having: Option<LExpr>,
    exprs: &mut [(String, LExpr)],
) -> Logical {
    let keys = group.len();
    let scope = Scope { keys, slots: aggs.iter_mut().map(argument).collect() };
    let mut slots =
        Slots { keys, indices: vec![None; aggs.len()], original: aggs, live: Vec::new() };
    for (_, expr) in exprs {
        let item = std::mem::replace(expr, null(LType::Unknown));
        *expr = slots.remap(scope.reduce(item).0);
    }
    let having = having.map(|e| slots.remap(scope.filter(e, None)));
    let input = source.restrict(group_guard(&group, having.as_ref()));
    let aggregate = Logical::Aggregate { input: Box::new(input), group, aggs: slots.live };
    match having {
        None => aggregate,
        Some(pred) => Logical::Filter { input: Box::new(aggregate), pred },
    }
}

/// A constant or a simple group-key null test can eliminate an input row
/// before row-dependent arithmetic. Without a key the group may exist even
/// when there is no input. Leave HAVING in place for that case.
fn group_guard(group: &[LExpr], having: Option<&LExpr>) -> Option<LExpr> {
    if group.is_empty() {
        return None;
    }
    match having? {
        LExpr::Lit(Literal::Bool(false)) => Some(boolean(false)),
        LExpr::IsNull { expr, negated } => {
            let LExpr::Column { index, .. } = expr.as_ref() else { return None };
            let key @ LExpr::Column { .. } = group.get(*index)? else { return None };
            Some(LExpr::IsNull { expr: Box::new(key.clone()), negated: *negated })
        }
        _ => None,
    }
}
