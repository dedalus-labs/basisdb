//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar expressions over one row, in Postgres's three-valued logic: a
//! boolean is `Bool` or `Null`, and NULL in gives NULL out.

use std::cmp::Ordering;

use basisdb_mvcc::Value;

use super::RowError;
use crate::logical::{ArithOp, CmpOp, LExpr, LType, Literal};

pub(crate) fn eval(expr: &LExpr, row: &[Value]) -> Result<Value, RowError> {
    match expr {
        LExpr::Column { index, .. } => Ok(row[*index].clone()),
        LExpr::Lit(lit) => Ok(to_value(lit)),
        LExpr::Arith { op, left, right, ty } => {
            let value = compute_arith(*op, &eval(left, row)?, &eval(right, row)?)?;
            if let Value::Int(n) = value {
                ty.check_integer(n)?;
            }
            Ok(value)
        }
        LExpr::Abs(e) => match eval(e, row)? {
            Value::Int(n) => checked_unary(expr, n.checked_abs()),
            Value::Null => Ok(Value::Null),
            _ => Err(RowError::Unsupported("abs over a non-integer".into())),
        },
        LExpr::Between { expr, low, high } => {
            let (x, l, h) = (eval(expr, row)?, eval(low, row)?, eval(high, row)?);
            if x == Value::Null {
                return Ok(Value::Null);
            }
            if (l != Value::Null && x < l) || (h != Value::Null && x > h) {
                return Ok(Value::Bool(false));
            }
            if l == Value::Null || h == Value::Null {
                return Ok(Value::Null);
            }
            Ok(Value::Bool(true))
        }
        LExpr::Neg(e) => match eval(e, row)? {
            Value::Int(n) => checked_unary(expr, n.checked_neg()),
            _ => Ok(Value::Null),
        },
        LExpr::Cmp { op, left, right } => {
            let (a, b) = (eval(left, row)?, eval(right, row)?);
            if a == Value::Null || b == Value::Null {
                return Ok(Value::Null);
            }
            Ok(Value::Bool(satisfies(*op, a.cmp(&b))))
        }
        LExpr::And(items) => fold_kleene(items, row, false),
        LExpr::Or(items) => fold_kleene(items, row, true),
        LExpr::Not(e) => Ok(match eval(e, row)? {
            Value::Bool(b) => Value::Bool(!b),
            _ => Value::Null,
        }),
        LExpr::IsNull { expr, negated } => {
            Ok(Value::Bool((eval(expr, row)? == Value::Null) != *negated))
        }
        LExpr::Like { expr, pattern } => match eval(expr, row)? {
            Value::Str(s) => Ok(Value::Bool(like(&s, pattern))),
            Value::Null => Ok(Value::Null),
            _ => Err(RowError::Corrupt("LIKE expected text".into())),
        },
        LExpr::In(e, list) => {
            let value = eval(e, row)?;
            if value == Value::Null {
                return Ok(Value::Null);
            }
            let items: Vec<Value> = list.iter().map(to_value).collect();
            if items.contains(&value) {
                Ok(Value::Bool(true))
            } else if items.contains(&Value::Null) {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(false))
            }
        }
        LExpr::Case { arms, otherwise, .. } => {
            for (when, then) in arms {
                if eval(when, row)? == Value::Bool(true) {
                    return eval(then, row);
                }
            }
            otherwise.as_ref().map_or(Ok(Value::Null), |e| eval(e, row))
        }
        LExpr::CastInt(e) => match eval(e, row)? {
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

/// `AND` is false if any item is, and `OR` true if any item is. Otherwise a NULL
/// item makes the whole NULL. `decisive` is the value that settles it.
fn fold_kleene(items: &[LExpr], row: &[Value], decisive: bool) -> Result<Value, RowError> {
    let mut unknown = false;
    for item in items {
        match eval(item, row)? {
            Value::Bool(b) if b == decisive => return Ok(Value::Bool(decisive)),
            Value::Bool(_) => {}
            _ => unknown = true,
        }
    }
    Ok(if unknown { Value::Null } else { Value::Bool(!decisive) })
}

/// Integer arithmetic that errors where Postgres's bigint does.
fn compute_arith(op: ArithOp, a: &Value, b: &Value) -> Result<Value, RowError> {
    let (&Value::Int(x), &Value::Int(y)) = (a, b) else {
        return Ok(Value::Null);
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
