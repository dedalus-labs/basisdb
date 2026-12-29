//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds scalar expressions with Postgres typing.

mod builtin;
mod call;
mod input;
mod membership;
mod pg;
pub(super) use pg::unnest;
mod temporal;
mod types;
mod window;
pub(super) use types::unify;
use types::{arith_type, is_compatible, is_numeric};

use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, DateTimeField, Expr, ExtractSyntax, InTarget,
    UnaryOperator, Value,
};

use super::scope::Scope;
use crate::error::{SqlError, unsupported};
use crate::logical::{ArithOp, CmpOp, DateField, LAgg, LExpr, LType, Literal};
use sqlparser::ast::Spanned;

/// Binds scalar expressions over `columns`. Aggregate calls are allowed only
/// when `aggs` collects them. Each becomes a slot column past the columns.
pub(super) struct Exprs<'a> {
    columns: &'a Scope<'a>,
    aggs: Option<&'a mut Vec<LAgg>>,
    windows: Option<&'a mut Vec<crate::logical::Window>>,
    clause: &'static str,
}

impl<'a> Exprs<'a> {
    pub(super) fn row(columns: &'a Scope<'a>, clause: &'static str) -> Self {
        Self { columns, aggs: None, windows: None, clause }
    }

    pub(super) fn grouped(columns: &'a Scope<'a>, aggs: &'a mut Vec<LAgg>) -> Self {
        Self { columns, aggs: Some(aggs), windows: None, clause: "" }
    }

    pub(super) fn projection(
        columns: &'a Scope<'a>,
        aggs: &'a mut Vec<LAgg>,
        windows: &'a mut Vec<crate::logical::Window>,
    ) -> Self {
        Self { columns, aggs: Some(aggs), windows: Some(windows), clause: "SELECT" }
    }

    /// The surrounding operation can supply the type omitted by a client.
    pub(super) fn bind_as(&mut self, expr: &Expr, ty: LType) -> Result<LExpr, SqlError> {
        match expr {
            Expr::Value(v) if matches!(v.value, Value::Placeholder(_)) => {
                super::parameters::resolve(&v.value, Some(ty))
            }
            _ => self.bind(expr),
        }
    }

    pub(super) fn bind(&mut self, expr: &Expr) -> Result<LExpr, SqlError> {
        if let Some(result) = crate::bits::bind(expr, |e| self.bind(e)) {
            return result.map_err(|e| match &e {
                SqlError::Bit(crate::bits::BitError::Digit { .. }) => e.at(expr.span().start),
                _ => e,
            });
        }
        match expr {
            Expr::IsTrue(e)
            | Expr::IsNotTrue(e)
            | Expr::IsFalse(e)
            | Expr::IsNotFalse(e)
            | Expr::IsUnknown(e)
            | Expr::IsNotUnknown(e) => self.truth(e, expr),
            Expr::Collate { expr, collation }
                if matches!(
                    crate::catalog::pg::name(collation).as_deref(),
                    Some("default" | "C")
                ) =>
            {
                self.bind(expr)
            }
            Expr::Array(array) => self.array(&array.elem),
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                let a = self.bind(left)?;
                let b = self.bind_as(right, a.ty())?;
                let a = input::implicit(a, b.ty(), left)?;
                let b = input::implicit(b, a.ty(), right)?;
                if !is_compatible(a.ty(), b.ty()) {
                    return Err(unsupported("incompatible IS DISTINCT FROM arguments"));
                }
                let negated = matches!(expr, Expr::IsNotDistinctFrom(..));
                let op = crate::catalog::pg::Builtin::Distinct { negated };
                Ok(LExpr::Call {
                    function: crate::logical::Function::Catalog(op),
                    args: vec![a, b],
                })
            }
            Expr::AnyOp { left, compare_op: BinaryOperator::Eq, right, .. } => {
                self.any_eq(left, right)
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                self.array_index(root, access_chain)
            }
            Expr::Identifier(id) => self.columns.resolve(None, id),
            Expr::CompoundIdentifier(ids) => match ids.as_slice() {
                [rel, id] => self.columns.resolve(Some(rel), id),
                _ => Err(unsupported("multi-part column paths")),
            },
            Expr::Subquery(q) => {
                let query = self.columns.subquery(q)?;
                let ty = single_type(&query)?;
                Ok(LExpr::Scalar { query, ty })
            }
            Expr::Exists { subquery, negated } => {
                let test = LExpr::Exists(self.columns.subquery(subquery)?);
                Ok(if *negated { LExpr::Not(Box::new(test)) } else { test })
            }
            Expr::In { expr, target: InTarget::Subquery(q), negated, global: false } => {
                let query = self.columns.subquery(q)?;
                let ty = single_type(&query)?;
                // A string literal acquires the type of the compared slot at bind time.
                let expr = match self.bind(expr)? {
                    LExpr::Lit(Literal::Text(text)) if ty.is_integer() => {
                        let n = crate::catalog::integer_text(&text, ty)?;
                        ty.check_integer(n)?;
                        LExpr::Lit(Literal::Int(n))
                    }
                    other => other,
                };
                if !is_compatible(expr.ty(), ty) || ty == LType::Json {
                    return Err(SqlError::Operator {
                        operator: "IN".into(),
                        operands: format!("{} and {ty}", expr.ty()),
                    });
                }
                let test = LExpr::Member { expr: Box::new(expr), query: query.into() };
                Ok(if *negated { LExpr::Not(Box::new(test)) } else { test })
            }
            Expr::Nested(inner) => {
                match super::sets::inline(std::slice::from_ref(inner.as_ref()), self.columns)? {
                    Some(e) => Ok(e),
                    None => self.bind(inner),
                }
            }
            Expr::Tuple(items) => super::sets::inline(items, self.columns)?
                .ok_or_else(|| unsupported("row expressions")),
            Expr::Between { expr, low, high, negated } => {
                let expr = self.bind(expr)?;
                let low = input::implicit(self.bind_as(low, expr.ty())?, expr.ty(), low)?;
                let high = input::implicit(self.bind_as(high, expr.ty())?, expr.ty(), high)?;
                let ty = unify("BETWEEN", expr.ty(), low.ty())?;
                let ty = unify("BETWEEN", ty, high.ty())?;
                if ty == LType::Json {
                    return Err(unsupported("BETWEEN over JSON"));
                }
                let between = LExpr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                };
                Ok(if *negated { LExpr::Not(Box::new(between)) } else { between })
            }
            Expr::Value(v) if matches!(v.value, Value::Placeholder(_)) => {
                super::parameters::resolve(&v.value, None)
            }
            Expr::Value(v) => literal(&v.value).map(LExpr::Lit),
            Expr::BinaryOp { left, op, right } => self.binary(left, op, right),
            Expr::UnaryOp { op: UnaryOperator::Not, expr } => {
                let e = self.bind(expr)?;
                boolean("NOT", &e)?;
                Ok(LExpr::Not(Box::new(e)))
            }
            Expr::UnaryOp { op: UnaryOperator::PGAbs, expr } => absolute(self.bind(expr)?),
            Expr::UnaryOp { op: UnaryOperator::Plus, expr } => {
                let operand = self.bind(expr)?;
                if is_numeric(operand.ty()) || operand.ty() == LType::Unknown {
                    return Ok(operand);
                }
                Err(SqlError::MissingUnary { op: '+', ty: operand.ty() }.at(expr.span().start))
            }
            // Bind the sign with the digits so the minimum bigint never
            // needs to be represented as a positive signed magnitude.
            Expr::UnaryOp { op: UnaryOperator::Minus, expr } => {
                if let Expr::Value(v) = expr.as_ref()
                    && let Value::Number(s, false) = &v.value
                    && s.bytes().all(|b| b.is_ascii_digit())
                {
                    let n = crate::catalog::integer_text(&format!("-{s}"), LType::Int)?;
                    return Ok(LExpr::Lit(Literal::Int(n)));
                }
                negate(self.bind(expr)?)
            }
            Expr::IsNull(e) => Ok(LExpr::IsNull { expr: Box::new(self.bind(e)?), negated: false }),
            Expr::IsNotNull(e) => {
                Ok(LExpr::IsNull { expr: Box::new(self.bind(e)?), negated: true })
            }
            Expr::Case { case_token: _, end_token: _, operand, conditions, else_result } => {
                self.case(operand.as_deref(), conditions, else_result.as_deref())
            }
            Expr::Cast {
                kind: CastKind::DoubleColon | CastKind::Cast,
                expr,
                data_type,
                format: None,
            } => self.cast(expr, data_type),
            Expr::Extract { field, syntax: ExtractSyntax::From, expr } => self.extract(field, expr),
            Expr::TypedString(typed) => input::typed(typed),
            Expr::Interval(interval) => temporal::bind_interval(interval),
            Expr::AtTimeZone { timestamp, time_zone } => self.timezone(time_zone, timestamp),
            Expr::Function(func) => self.function(func),
            Expr::Like { expr, pattern, negated, any: false, escape_char: None } => {
                let expr = self.bind_as(expr, LType::Text)?;
                let pattern = self.bind_as(pattern, LType::Text)?;
                let (left, right) = (expr.ty(), pattern.ty());
                if !is_compatible(left, LType::Text) || !is_compatible(right, LType::Text) {
                    let op = if *negated { "!~~" } else { "~~" };
                    return Err(SqlError::MissingOperator(format!("{left} {op} {right}")));
                }
                // Describe supplies a typed NULL. Bound portals supply the
                // actual text or NULL at the same parameter position.
                let pattern = match pattern {
                    LExpr::Lit(Literal::Text(p)) | LExpr::Typed { value: Literal::Text(p), .. } => {
                        Some(p)
                    }
                    LExpr::Lit(Literal::Null) | LExpr::Typed { value: Literal::Null, .. } => None,
                    _ => return Err(unsupported("a non-literal LIKE pattern")),
                };
                let test = LExpr::Like { expr: Box::new(expr), pattern };
                Ok(if *negated { LExpr::Not(Box::new(test)) } else { test })
            }
            Expr::In { expr, target: InTarget::List(items), negated, global: false } => {
                let list = self.in_list(expr, items)?;
                Ok(if *negated { LExpr::Not(Box::new(list)) } else { list })
            }
            other => Err(unsupported(format!("the expression {other}"))),
        }
    }

    fn binary(
        &mut self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
    ) -> Result<LExpr, SqlError> {
        if let Some(op) = self.pg_operator(left, op, right)? {
            return Ok(op);
        }
        if matches!(op, BinaryOperator::Overlaps) {
            return self.overlaps(left, right);
        }
        if let BinaryOperator::Arrow | BinaryOperator::LongArrow = op {
            return self.get(left, *op == BinaryOperator::LongArrow, right);
        }
        let (l, r) = if matches!(left, Expr::Value(v) if matches!(v.value, Value::Placeholder(_))) {
            let r = self.bind(right)?;
            (self.bind_as(left, r.ty())?, r)
        } else {
            let l = self.bind(left)?;
            let r = self.bind_as(right, l.ty())?;
            (l, r)
        };
        temporal::check_clock_operator(op, l.ty(), r.ty()).map_err(|e| e.at(left.span().end))?;
        let cmp = |op| {
            let lhs = input::implicit(l.clone(), r.ty(), left)?;
            let rhs = input::implicit(r.clone(), l.ty(), right)?;
            cmp(op, lhs, rhs)
        };
        let arith = match op {
            BinaryOperator::Eq => return cmp(CmpOp::Eq),
            BinaryOperator::NotEq => return cmp(CmpOp::Ne),
            BinaryOperator::Lt => return cmp(CmpOp::Lt),
            BinaryOperator::LtEq => return cmp(CmpOp::Le),
            BinaryOperator::Gt => return cmp(CmpOp::Gt),
            BinaryOperator::GtEq => return cmp(CmpOp::Ge),
            BinaryOperator::And => return logic("AND", l, r, LExpr::And),
            BinaryOperator::Or => return logic("OR", l, r, LExpr::Or),
            BinaryOperator::Modulo if l.ty().is_integer() && r.ty().is_integer() => {
                let ty = unify("%", l.ty(), r.ty())?;
                return Ok(LExpr::Call {
                    function: crate::logical::Function::Modulo(ty),
                    args: vec![l, r],
                });
            }
            BinaryOperator::PGExp => return builtin::power((l, left), (r, right)),
            BinaryOperator::Plus => ArithOp::Add,
            BinaryOperator::Minus => ArithOp::Sub,
            BinaryOperator::Multiply => ArithOp::Mul,
            BinaryOperator::Divide => ArithOp::Div,
            other => return Err(unsupported(format!("the operator {other}"))),
        };
        let (l, r) = match (l.ty(), r.ty()) {
            (ty, LType::Text) if ty.is_float() => (l, input::implicit(r, ty, right)?),
            (LType::Text, ty) if ty.is_float() => (input::implicit(l, ty, left)?, r),
            _ => temporal::factors(arith, (l, left), (r, right))?,
        };
        let ty = arith_type(arith, l.ty(), r.ty()).ok_or_else(|| {
            unsupported(format!("the operator {op} on {} and {}", l.ty(), r.ty()))
        })?;
        Ok(LExpr::Arith { op: arith, left: Box::new(l), right: Box::new(r), ty })
    }

    fn get(&mut self, left: &Expr, text: bool, right: &Expr) -> Result<LExpr, SqlError> {
        let base = self.bind(left)?;
        let operator = if text { "->>" } else { "->" };
        if base.ty() != LType::Json {
            return Err(SqlError::Operator {
                operator: operator.into(),
                operands: base.ty().to_string(),
            });
        }
        let Expr::Value(v) = right else {
            return Err(unsupported(format!("{operator} with a key other than a string literal")));
        };
        let Value::SingleQuotedString(key) = &v.value else {
            return Err(unsupported(format!("{operator} with a key other than a string literal")));
        };
        Ok(LExpr::Get { base: Box::new(base), key: key.clone(), text })
    }

    fn case(
        &mut self,
        operand: Option<&Expr>,
        conditions: &[CaseWhen],
        otherwise: Option<&Expr>,
    ) -> Result<LExpr, SqlError> {
        let operand = operand.map(|expr| self.bind(expr).map(Box::new)).transpose()?;
        let mut arms = Vec::with_capacity(conditions.len());
        let mut ty = LType::Unknown;
        for CaseWhen { condition, result } in conditions {
            let when = self.bind(condition)?;
            if let Some(base) = &operand {
                if !is_compatible(base.ty(), when.ty()) || base.ty() == LType::Json {
                    return Err(SqlError::Operator {
                        operator: "=".into(),
                        operands: format!("{} and {}", base.ty(), when.ty()),
                    });
                }
            } else {
                boolean("CASE", &when)?;
            }
            let then = self.bind(result)?;
            ty = unify("CASE", ty, then.ty())?;
            arms.push((when, then));
        }
        let mut otherwise = otherwise
            .map(|e| {
                let value = self.bind(e)?;
                if matches!(ty, LType::Array(_)) {
                    input::implicit(value, ty, e)
                } else {
                    Ok(value)
                }
            })
            .transpose()?;
        if let Some(e) = &otherwise {
            ty = unify("CASE", ty, e.ty())?;
        }
        for then in arms.iter_mut().map(|(_, value)| value).chain(&mut otherwise) {
            coerce(then, ty);
        }
        Ok(LExpr::Case { operand, arms, otherwise: otherwise.map(Box::new), ty })
    }

    fn extract(&mut self, field: &DateTimeField, expr: &Expr) -> Result<LExpr, SqlError> {
        let expr = self.bind(expr)?;
        if matches!(
            expr.ty().base(),
            LType::Time(_) | LType::Timetz(_) | LType::Date | LType::Timestamp
        ) || (expr.ty() == LType::Interval && !matches!(expr, LExpr::Arith { .. }))
            || (expr.ty().base() == LType::Timestamptz
                && !matches!(expr, LExpr::ToTimestamp(_) | LExpr::Arith { .. } | LExpr::Get { .. }))
        {
            return Ok(LExpr::DatePart {
                expr: Box::new(expr),
                unit: field.to_string(),
                ty: LType::Numeric,
            });
        }
        let field = match (field, expr.ty()) {
            (DateTimeField::Hour, LType::Timestamptz) => DateField::Hour,
            (DateTimeField::Epoch, LType::Timestamptz | LType::Interval) => DateField::Epoch,
            (field, ty) => return Err(unsupported(format!("EXTRACT({field} FROM {ty})"))),
        };
        Ok(LExpr::Extract { field, expr: Box::new(expr) })
    }

    fn aggregate(&mut self, agg: LAgg) -> Result<LExpr, SqlError> {
        let width = self.columns.fields.len();
        let Some(aggs) = self.aggs.as_deref_mut() else {
            return Err(SqlError::AggregateNotAllowed(self.clause));
        };
        let ty = agg.ty();
        let index = aggs.iter().position(|a| *a == agg).unwrap_or_else(|| {
            aggs.push(agg);
            aggs.len() - 1
        });
        Ok(LExpr::Column { index: width + index, ty })
    }
}

/// A common output slot must have the same representation on every path.
pub(super) fn coerce(expr: &mut LExpr, ty: LType) {
    if (ty.is_float() || matches!(ty, LType::Numeric | LType::Oid))
        && expr.ty() != ty
        && expr.ty() != LType::Unknown
    {
        let input = std::mem::replace(expr, LExpr::Lit(Literal::Null));
        *expr = LExpr::Cast { expr: Box::new(input), ty };
    }
}

fn absolute(expr: LExpr) -> Result<LExpr, SqlError> {
    if !expr.ty().is_integer() && !expr.ty().is_float() && expr.ty() != LType::Unknown {
        return Err(unsupported(format!("abs({})", expr.ty())));
    }
    Ok(LExpr::Abs(Box::new(expr)))
}

/// A minus sign on a number literal is part of the literal, as Postgres reads it.
fn negate(e: LExpr) -> Result<LExpr, SqlError> {
    match e {
        LExpr::Lit(Literal::Int(n)) => n
            .checked_neg()
            .map(|n| LExpr::Lit(Literal::Int(n)))
            .ok_or_else(|| unsupported(format!("the number -{n}"))),
        e if is_numeric(e.ty()) || matches!(e.ty(), LType::Interval | LType::Unknown) => {
            Ok(LExpr::Neg(Box::new(e)))
        }
        e => Err(SqlError::Operator { operator: "-".into(), operands: e.ty().to_string() }),
    }
}

fn cmp(op: CmpOp, l: LExpr, r: LExpr) -> Result<LExpr, SqlError> {
    if !is_compatible(l.ty(), r.ty()) || l.ty() == LType::Json {
        return Err(SqlError::Operator {
            operator: op.to_string(),
            operands: format!("{} and {}", l.ty(), r.ty()),
        });
    }
    Ok(LExpr::Cmp { op, left: Box::new(l), right: Box::new(r) })
}

/// `AND` and `OR` flatten nested runs of themselves.
fn logic(
    clause: &'static str,
    l: LExpr,
    r: LExpr,
    make: fn(Vec<LExpr>) -> LExpr,
) -> Result<LExpr, SqlError> {
    boolean(clause, &l)?;
    boolean(clause, &r)?;
    let mut items = Vec::new();
    for e in [l, r] {
        match (clause, e) {
            ("AND", LExpr::And(inner)) | ("OR", LExpr::Or(inner)) => items.extend(inner),
            (_, e) => items.push(e),
        }
    }
    Ok(make(items))
}

/// A NULL is a boolean of unknown truth wherever a boolean is required.
pub(super) fn boolean(clause: &'static str, e: &LExpr) -> Result<(), SqlError> {
    match e.ty() {
        LType::Bool | LType::Unknown => Ok(()),
        ty => Err(SqlError::NotBoolean { clause, ty }),
    }
}

fn single_type(query: &crate::logical::Logical) -> Result<LType, SqlError> {
    let [(_, e)] = query.columns() else {
        return Err(SqlError::Syntax("Subquery must return only one column".into()));
    };
    Ok(e.ty())
}

fn literal(value: &Value) -> Result<Literal, SqlError> {
    match value {
        Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) => {
            Ok(Literal::Text(s.clone()))
        }
        Value::Number(n, false)
            if n.trim_start_matches('-').bytes().all(|b| b.is_ascii_digit()) =>
        {
            n.parse().map(Literal::Int).map_err(|_| SqlError::IntegerRange(LType::Int))
        }
        Value::Number(n, false) => crate::input::parse(n, LType::Numeric),
        Value::Boolean(b) => Ok(Literal::Bool(*b)),
        Value::Null => Ok(Literal::Null),
        other => Err(unsupported(format!("the literal {other}"))),
    }
}
