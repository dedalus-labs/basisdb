//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar expressions over one row, in Postgres's three-valued logic: a
//! boolean is `Bool` or `Null`, and NULL in gives NULL out.

use std::cmp::Ordering;

use basisdb_mvcc::Value;

use super::{Execution, RowError, numeric};
use crate::logical::{ArithOp, CmpOp, LExpr, LType, Literal};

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
            LExpr::Scalar { query, .. } => {
                let mut rows = self.nested(query, row)?;
                if rows.len() > 1 {
                    return Err(RowError::Cardinality);
                }
                Ok(rows.pop().and_then(|mut r| r.pop()).unwrap_or(Value::Null))
            }
            LExpr::Exists(query) => {
                // An existence test has no demand for the projection's values.
                let mut input = &**query;
                while let crate::logical::Logical::Project { input: next, .. }
                | crate::logical::Logical::Sort { input: next, .. } = input
                {
                    input = next;
                }
                Ok(Value::Bool(!self.nested(input, row)?.is_empty()))
            }
            LExpr::Member { expr, query } => {
                let key = self.eval(expr, row)?;
                let mut answer = Value::Bool(false);
                for item in self.nested(query, row)? {
                    if key == Value::Null || item[0] == Value::Null {
                        answer = Value::Null;
                    } else if numeric::compare(
                        &key,
                        expr.ty(),
                        &item[0],
                        query.columns()[0].1.ty(),
                    )?
                    .is_eq()
                    {
                        return Ok(Value::Bool(true));
                    }
                }
                Ok(answer)
            }
            LExpr::Column { index, .. } => Ok(row[*index].clone()),
            LExpr::Lit(lit) => Ok(to_value(lit)),
            LExpr::Arith { op, left, right, ty } => {
                let value = compute_arith(*op, &self.eval(left, row)?, &self.eval(right, row)?)?;
                if let Value::Int(n) = value {
                    ty.check_integer(n)?;
                }
                Ok(value)
            }
            LExpr::Abs(e) => match self.eval(e, row)? {
                Value::Int(n) => checked_unary(expr, n.checked_abs()),
                Value::Null => Ok(Value::Null),
                _ => Err(RowError::Unsupported("abs over a non-integer".into())),
            },
            LExpr::Between { expr, low, high } => {
                let (x, l, h) =
                    (self.eval(expr, row)?, self.eval(low, row)?, self.eval(high, row)?);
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
            LExpr::Neg(e) => match self.eval(e, row)? {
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
            LExpr::Like { expr, pattern } => match self.eval(expr, row)? {
                Value::Str(s) => Ok(Value::Bool(like(&s, pattern))),
                Value::Null => Ok(Value::Null),
                _ => Err(RowError::Corrupt("LIKE expected text".into())),
            },
            LExpr::In(e, list) => {
                let value = self.eval(e, row)?;
                if value == Value::Null {
                    return Ok(Value::Null);
                }
                let mut answer = Value::Bool(false);
                for item in list {
                    if *item == Literal::Null {
                        answer = Value::Null;
                    } else if numeric::compare(&value, e.ty(), &to_value(item), item.ty())?.is_eq()
                    {
                        return Ok(Value::Bool(true));
                    }
                }
                Ok(answer)
            }
            LExpr::Coalesce { items, .. } => {
                for expr in items {
                    let value = self.eval(expr, row)?;
                    if value != Value::Null {
                        return Ok(value);
                    }
                }
                Ok(Value::Null)
            }
            LExpr::Case { operand, arms, otherwise, .. } => {
                let key = operand
                    .as_ref()
                    .map(|e| self.eval(e, row))
                    .transpose()?
                    .unwrap_or(Value::Bool(true));
                for (when, then) in arms {
                    if key != Value::Null {
                        let test = self.eval(when, row)?;
                        let ty = operand.as_ref().map_or(crate::logical::LType::Bool, |e| e.ty());
                        if test != Value::Null
                            && numeric::compare(&key, ty, &test, when.ty())?.is_eq()
                        {
                            return self.eval(then, row);
                        }
                    }
                }
                otherwise.as_ref().map_or(Ok(Value::Null), |e| self.eval(e, row))
            }
            LExpr::CastInt(e) if e.ty() == crate::logical::LType::Numeric => {
                use bigdecimal::{RoundingMode, ToPrimitive};
                let value = self.eval(e, row)?;
                if value == Value::Null {
                    return Ok(value);
                }
                numeric::decimal(&value)?
                    .with_scale_round(0, RoundingMode::HalfUp)
                    .to_i64()
                    .map(Value::Int)
                    .ok_or(crate::SqlError::IntegerRange(crate::logical::LType::Int).into())
            }
            LExpr::CastInt(e) => match self.eval(e, row)? {
                Value::Str(s) => Ok(Value::Int(crate::catalog::integer_text(&s, LType::Int)?)),
                other => Ok(other),
            },
            LExpr::Epoch => Ok(Value::Int(0)),
            LExpr::IntervalMicros(n) => Ok(Value::Int(*n)),
            LExpr::Get { .. } | LExpr::ToTimestamp(_) | LExpr::Extract { .. } => {
                Err(RowError::Unsupported(expr.to_string()))
            }
        }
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

pub(crate) fn to_value(lit: &Literal) -> Value {
    match lit {
        Literal::Text(s) => Value::Str(s.clone()),
        Literal::Int(n) | Literal::Timestamp(n) => Value::Int(*n),
        Literal::Bytes(data) => Value::Bytes(data.clone()),
        Literal::Bool(b) => Value::Bool(*b),
        Literal::Null => Value::Null,
    }
}

/// Match by Unicode scalar. On mismatch the last % can consume one
/// more character, so this needs neither recursion nor a dynamic regex.
fn like(text: &str, pattern: &str) -> bool {
    let mut input = text.chars();
    let mut tokens = pattern.chars();
    let mut wildcard = None;
    loop {
        let token = tokens.next();
        if token == Some('%') {
            wildcard = Some((input.clone(), tokens.clone()));
            continue;
        }
        match (token, input.next()) {
            (None, None) => return true,
            (Some('_'), Some(_)) => continue,
            (Some('\\'), Some(c)) if tokens.next() == Some(c) => continue,
            (Some(t), Some(c)) if t != '\\' && t == c => continue,
            _ => {}
        }
        let Some((start, rest)) = &mut wildcard else {
            return false;
        };
        if start.next().is_none() {
            return false;
        }
        input = start.clone();
        tokens = rest.clone();
    }
}

fn checked_unary(expr: &LExpr, result: Option<i64>) -> Result<Value, RowError> {
    let n = result.ok_or_else(|| RowError::Overflow(expr.to_string()))?;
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

/// Integer arithmetic that errors where Postgres's bigint does.
fn compute_arith(op: ArithOp, a: &Value, b: &Value) -> Result<Value, RowError> {
    if a == &Value::Null || b == &Value::Null {
        return Ok(Value::Null);
    }
    let (&Value::Int(x), &Value::Int(y)) = (a, b) else {
        return Err(RowError::Unsupported("non-integer arithmetic".into()));
    };
    let result = match op {
        ArithOp::Add => x.checked_add(y),
        ArithOp::Sub => x.checked_sub(y),
        ArithOp::Mul => x.checked_mul(y),
        ArithOp::Div if y == 0 => return Err(RowError::DivisionByZero),
        ArithOp::Div => x.checked_div(y),
    };
    result.map(Value::Int).ok_or_else(|| {
        let symbol = match op {
            ArithOp::Add => "+",
            ArithOp::Sub => "-",
            ArithOp::Mul => "*",
            ArithOp::Div => "/",
        };
        RowError::Overflow(format!("{x} {symbol} {y}"))
    })
}
