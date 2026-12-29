//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar expressions over one row, in Postgres's three-valued logic: a
//! boolean is `Bool` or `Null`, and NULL in gives NULL out.

use std::cmp::Ordering;

use basisdb_mvcc::Value;

use super::{Execution, RowError, numeric};
use crate::logical::{CmpOp, Function, LExpr, LType, Literal, Logical};

/// Whether a WHERE or HAVING predicate keeps `row`. Only TRUE keeps it, so
/// NULL drops it like FALSE.
pub(crate) fn keeps(pred: &crate::logical::LExpr, row: &[Value]) -> Result<bool, RowError> {
    Ok(eval(pred, row)? == Value::Bool(true))
}

pub(crate) fn eval(expr: &LExpr, row: &[Value]) -> Result<Value, RowError> {
    Execution::new(&mut crate::Planner::new(0), &mut |_, _| {
        Err(RowError::Unsupported("a scan in a closed expression".into()))
    })
    .eval(expr, row)
}

impl Execution<'_> {
    pub(super) fn eval(&mut self, expr: &LExpr, row: &[Value]) -> Result<Value, RowError> {
        match expr {
            LExpr::Capture { depth, index, .. } => self
                .outer
                .iter()
                .rev()
                .nth(*depth)
                .and_then(|outer| outer.get(*index))
                .cloned()
                .ok_or_else(|| RowError::Corrupt("unbound outer slot".into())),
            LExpr::Scalar { query, .. } => self.scalar(query, row),
            LExpr::Exists(query) => self.exists(query, row),
            LExpr::Member { expr, query } => {
                let key = self.eval(expr, row)?;
                let ty = query.columns()[0].1.ty();
                if numeric::binary_equality(expr.ty(), ty)
                    && let Some(answer) = self.member(query, &key)?
                {
                    return Ok(answer);
                }
                membership(
                    &key,
                    expr.ty(),
                    self.nested(query, row)?.into_iter().map(|mut r| {
                        r.pop()
                            .map(|v| (v, ty))
                            .ok_or_else(|| RowError::Corrupt("empty IN row".into()))
                    }),
                )
            }
            LExpr::Column { index, .. } => Ok(row[*index].clone()),
            LExpr::Lit(lit) | LExpr::Typed { value: lit, .. } => Ok(to_value(lit)),
            LExpr::Call { function, args } => self.call(function, args, row),
            LExpr::Bit { op, args } => {
                let args =
                    args.iter().map(|arg| self.eval(arg, row)).collect::<Result<Vec<_>, _>>()?;
                Ok(op.eval(&args)?)
            }
            LExpr::Cast { expr, ty } => {
                crate::input::convert(self.eval(expr, row)?, expr.ty(), *ty)
            }
            LExpr::InputValid { expr, target } => match self.eval(expr, row)? {
                Value::Null => Ok(Value::Null),
                Value::Str(text) => Ok(Value::Bool(target.validate(&text).is_ok())),
                _ => Err(RowError::Corrupt("input argument must be text".into())),
            },
            LExpr::DatePart { expr, unit, ty } => {
                crate::input::date_part(self.eval(expr, row)?, expr.ty(), unit, *ty)
            }
            LExpr::Arith { op, left, right, ty } => {
                let x = self.eval(left, row)?;
                let y = self.eval(right, row)?;
                super::arithmetic::compute(*op, (&x, left.ty()), (&y, right.ty()), *ty)
            }
            LExpr::Abs(e) => match self.eval(e, row)? {
                Value::Int(n) => checked_unary(expr, n.checked_abs()),
                Value::Float(n) => Ok(Value::Float(crate::float::ordered(n.get().abs()))),
                Value::Null => Ok(Value::Null),
                _ => Err(RowError::Unsupported("abs over a non-integer".into())),
            },
            LExpr::Between { expr, low, high } => self.between(expr, low, high, row),
            LExpr::Neg(e) => match self.eval(e, row)? {
                Value::Bytes(bytes) if e.ty() == LType::Interval => {
                    Ok(Value::Bytes(crate::interval::Interval::decode(&bytes)?.neg()?.encode()))
                }
                Value::Float(n) => Ok(Value::Float(crate::float::ordered(-n.get()))),
                Value::Int(n) => checked_unary(expr, n.checked_neg()),
                Value::Null => Ok(Value::Null),
                v => Ok(Value::Str((-numeric::decimal(&v)?).to_plain_string())),
            },
            LExpr::Cmp { op, left, right } => {
                let (a, b) = (self.eval(left, row)?, self.eval(right, row)?);
                if a == Value::Null || b == Value::Null {
                    return Ok(Value::Null);
                }
                Ok(Value::Bool(satisfies(*op, numeric::compare(&a, left.ty(), &b, right.ty())?)))
            }
            LExpr::And(items) => self.fold_kleene(items, row, false),
            LExpr::Or(items) => self.fold_kleene(items, row, true),
            LExpr::Not(e) => Ok(match self.eval(e, row)? {
                Value::Bool(b) => Value::Bool(!b),
                _ => Value::Null,
            }),
            LExpr::IsNull { expr, negated } => {
                Ok(Value::Bool((self.eval(expr, row)? == Value::Null) != *negated))
            }
            LExpr::Like { expr, pattern } => match (self.eval(expr, row)?, pattern) {
                (Value::Str(s), Some(p)) => Ok(Value::Bool(like(&s, p)?)),
                (Value::Null, _) | (_, None) => Ok(Value::Null),
                _ => Err(RowError::Corrupt("LIKE expected text".into())),
            },
            LExpr::In(e, list) => membership(
                &self.eval(e, row)?,
                e.ty(),
                list.iter().map(|v| self.eval(v, row).map(|item| (item, v.ty()))),
            ),
            LExpr::Coalesce { items, .. } => self.coalesce(items, row),
            LExpr::Case { operand, arms, otherwise, .. } => {
                self.case(operand.as_deref(), arms, otherwise.as_deref(), row)
            }
            LExpr::CastInt(e) => crate::input::convert(self.eval(e, row)?, e.ty(), LType::Int),
            LExpr::Epoch => Ok(Value::Int(0)),
            LExpr::IntervalMicros(n) => Ok(Value::Bytes(
                crate::interval::Interval { micros: *n, ..Default::default() }.encode(),
            )),
            LExpr::Extract { field, expr } => {
                let unit = match field {
                    crate::logical::DateField::Hour => "hour",
                    crate::logical::DateField::Epoch => "epoch",
                };
                crate::input::date_part(self.eval(expr, row)?, expr.ty(), unit, LType::Numeric)
            }
            LExpr::ToTimestamp(e) => self.timestamp(e, row),
            LExpr::Get { .. } => Err(RowError::Unsupported(expr.to_string())),
        }
    }

    fn scalar(&mut self, query: &Logical, row: &[Value]) -> Result<Value, RowError> {
        let mut rows = self.nested(query, row)?;
        if rows.len() > 1 {
            return Err(RowError::Cardinality);
        }
        Ok(rows.pop().and_then(|mut r| r.pop()).unwrap_or(Value::Null))
    }

    fn exists(&mut self, query: &Logical, row: &[Value]) -> Result<Value, RowError> {
        // An existence test has no demand for the projection's values.
        let mut input = query;
        while let crate::logical::Logical::Project { input: next, .. }
        | crate::logical::Logical::Sort { input: next, .. } = input
        {
            input = next;
        }
        Ok(Value::Bool(!self.nested(input, row)?.is_empty()))
    }

    fn call(
        &mut self,
        function: &Function,
        args: &[LExpr],
        row: &[Value],
    ) -> Result<Value, RowError> {
        let values = args.iter().map(|arg| self.eval(arg, row)).collect::<Result<Vec<_>, _>>()?;
        let Function::Catalog(op) = function else {
            return super::function::eval(function, args, &values);
        };
        if let crate::catalog::pg::Builtin::Distinct { negated } = op {
            let [left, right] = values.as_slice() else {
                return Err(RowError::Corrupt("distinct arity".into()));
            };
            let equal = if *left == Value::Null || *right == Value::Null {
                left == right
            } else {
                numeric::compare(left, args[0].ty(), right, args[1].ty())?.is_eq()
            };
            return Ok(Value::Bool(equal == *negated));
        }
        if let crate::catalog::pg::Builtin::JoinArray(input) = op {
            let [Value::Str(delimiter)] = values.as_slice() else {
                return Ok(Value::Null);
            };
            let mut elements = Vec::new();
            for mut row in self.nested(input, row)? {
                match row.pop() {
                    Some(Value::Str(s)) => elements.push(s),
                    Some(Value::Null) => {}
                    _ => {
                        return Err(RowError::Unsupported("non-text array element".into()));
                    }
                }
            }
            return Ok(Value::Str(elements.join(delimiter)));
        }
        op.eval(&values, |table| (self.read)(table, None))
    }

    fn between(
        &mut self,
        expr: &LExpr,
        low: &LExpr,
        high: &LExpr,
        row: &[Value],
    ) -> Result<Value, RowError> {
        let (x, l, h) = (self.eval(expr, row)?, self.eval(low, row)?, self.eval(high, row)?);
        if x == Value::Null {
            return Ok(Value::Null);
        }
        if (l != Value::Null && numeric::compare(&x, expr.ty(), &l, low.ty())?.is_lt())
            || (h != Value::Null && numeric::compare(&x, expr.ty(), &h, high.ty())?.is_gt())
        {
            return Ok(Value::Bool(false));
        }
        if l == Value::Null || h == Value::Null {
            return Ok(Value::Null);
        }
        Ok(Value::Bool(true))
    }

    fn coalesce(&mut self, items: &[LExpr], row: &[Value]) -> Result<Value, RowError> {
        for expr in items {
            let value = self.eval(expr, row)?;
            if value != Value::Null {
                return Ok(value);
            }
        }
        Ok(Value::Null)
    }

    fn case(
        &mut self,
        operand: Option<&LExpr>,
        arms: &[(LExpr, LExpr)],
        otherwise: Option<&LExpr>,
        row: &[Value],
    ) -> Result<Value, RowError> {
        let key =
            operand.as_ref().map(|e| self.eval(e, row)).transpose()?.unwrap_or(Value::Bool(true));
        if key != Value::Null {
            for (when, then) in arms {
                let test = self.eval(when, row)?;
                let ty = operand.as_ref().map_or(crate::logical::LType::Bool, |e| e.ty());
                if test != Value::Null && numeric::compare(&key, ty, &test, when.ty())?.is_eq() {
                    return self.eval(then, row);
                }
            }
        }
        otherwise.as_ref().map_or(Ok(Value::Null), |e| self.eval(e, row))
    }

    fn timestamp(&mut self, e: &LExpr, row: &[Value]) -> Result<Value, RowError> {
        let value = self.eval(e, row)?;
        if value == Value::Null {
            return Ok(Value::Null);
        }
        let seconds = super::arithmetic::float(&value)?;
        let micros = crate::temporal::to_timestamp(seconds).map_err(crate::SqlError::from)?;
        Ok(Value::Int(micros))
    }

    /// `AND` is false if any item is, and `OR` true if any item is. Otherwise a NULL
    /// item makes the whole NULL. `decisive` is the value that settles it.
    fn fold_kleene(
        &mut self,
        items: &[LExpr],
        row: &[Value],
        decisive: bool,
    ) -> Result<Value, RowError> {
        let mut unknown = false;
        for item in items {
            match self.eval(item, row)? {
                Value::Bool(b) if b == decisive => return Ok(Value::Bool(decisive)),
                Value::Bool(_) => {}
                _ => unknown = true,
            }
        }
        Ok(if unknown { Value::Null } else { Value::Bool(!decisive) })
    }
}

/// An empty right side is false even for a null probe. A null comparison
/// leaves the result unknown unless a later element actually matches.
fn membership(
    key: &Value,
    ty: LType,
    values: impl Iterator<Item = Result<(Value, LType), RowError>>,
) -> Result<Value, RowError> {
    let mut answer = Value::Bool(false);
    for item in values {
        let (v, vt) = item?;
        if *key == Value::Null || v == Value::Null {
            answer = Value::Null;
        } else if numeric::compare(key, ty, &v, vt)?.is_eq() {
            return Ok(Value::Bool(true));
        }
    }
    Ok(answer)
}

pub(crate) fn to_value(lit: &Literal) -> Value {
    match lit {
        Literal::Text(s) | Literal::Decimal(s) => Value::Str(s.clone()),
        Literal::Float(n) => Value::Float(*n),
        Literal::Int(n) | Literal::Timestamp(n) => Value::Int(*n),
        Literal::Bytes(data) => Value::Bytes(data.clone()),
        Literal::Bool(b) => Value::Bool(*b),
        Literal::Null => Value::Null,
    }
}

/// Match by Unicode scalar. On mismatch the last % can consume one
/// more character, so this needs neither recursion nor a dynamic regex.
fn like(text: &str, pattern: &str) -> Result<bool, RowError> {
    let mut input = text.chars();
    let mut tokens = pattern.chars();
    let mut wildcard = None;
    loop {
        let token = tokens.next();
        if token == Some('%') {
            if input.as_str().is_empty() {
                return Ok(tokens.all(|c| c == '%'));
            }
            // PostgreSQL's MatchText consumes adjacent wildcards before
            // inspecting the next escaped literal, even if _ used the last
            // character. A missing literal is an error only if reached.
            while tokens.as_str().starts_with(['%', '_']) {
                if tokens.next() == Some('_') && input.next().is_none() {
                    return Ok(false);
                }
            }
            match tokens.as_str() {
                "" => return Ok(true),
                "\\" => return Err(crate::SqlError::InvalidLikeEscape.into()),
                _ => {}
            }
            wildcard = Some((input.clone(), tokens.clone()));
            continue;
        }
        match (token, input.next()) {
            (None, None) => return Ok(true),
            (Some('_'), Some(_)) => continue,
            (Some('\\'), Some(c)) => {
                if tokens.next().ok_or(crate::SqlError::InvalidLikeEscape)? == c {
                    continue;
                }
            }
            (Some(t), Some(c)) if t == c => continue,
            _ => {}
        }
        let Some((start, rest)) = &mut wildcard else {
            return Ok(false);
        };
        if start.next().is_none() {
            return Ok(false);
        }
        input = start.clone();
        tokens = rest.clone();
    }
}

fn checked_unary(expr: &LExpr, result: Option<i64>) -> Result<Value, RowError> {
    let n = result.ok_or(crate::SqlError::IntegerRange(expr.ty()))?;
    expr.ty().check_integer(n)?;
    Ok(Value::Int(n))
}

fn satisfies(op: CmpOp, ordering: Ordering) -> bool {
    match op {
        CmpOp::Eq => ordering == Ordering::Equal,
        CmpOp::Ne => ordering != Ordering::Equal,
        CmpOp::Lt => ordering == Ordering::Less,
        CmpOp::Le => ordering != Ordering::Greater,
        CmpOp::Gt => ordering == Ordering::Greater,
        CmpOp::Ge => ordering != Ordering::Less,
    }
}
