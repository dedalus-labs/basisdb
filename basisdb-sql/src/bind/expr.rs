//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Binds scalar expressions with Postgres typing.

mod temporal;

use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, DataType, DateTimeField, DuplicateTreatment, Expr,
    ExtractSyntax, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
    Ident, InTarget, UnaryOperator, Value,
};

use super::{ident_name, object_name, reject};
use crate::error::{SqlError, unsupported};
use crate::logical::{ArithOp, CmpOp, DateField, LAgg, LExpr, LType, Literal};

/// Binds scalar expressions over `columns`. Aggregate calls are allowed only
/// when `aggs` collects them. Each becomes a slot column past the columns.
pub(super) struct Exprs<'a> {
    columns: &'a [(String, LType)],
    aggs: Option<&'a mut Vec<LAgg>>,
    clause: &'static str,
}

impl<'a> Exprs<'a> {
    pub(super) fn row(columns: &'a [(String, LType)], clause: &'static str) -> Self {
        Self { columns, aggs: None, clause }
    }

    pub(super) fn grouped(columns: &'a [(String, LType)], aggs: &'a mut Vec<LAgg>) -> Self {
        Self { columns, aggs: Some(aggs), clause: "" }
    }

    pub(super) fn bind(&mut self, expr: &Expr) -> Result<LExpr, SqlError> {
        match expr {
            Expr::Identifier(id) => column(self.columns, id),
            Expr::Nested(inner) => self.bind(inner),
            Expr::Between { expr, low, high, negated } => {
                let expr = self.bind(expr)?;
                let low = self.bind(low)?;
                let high = self.bind(high)?;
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
            Expr::Value(v) => literal(&v.value).map(LExpr::Lit),
            Expr::BinaryOp { left, op, right } => self.binary(left, op, right),
            Expr::UnaryOp { op: UnaryOperator::Not, expr } => {
                let e = self.bind(expr)?;
                boolean("NOT", &e)?;
                Ok(LExpr::Not(Box::new(e)))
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
            Expr::Case { case_token: _, end_token: _, operand: None, conditions, else_result } => {
                self.case(conditions, else_result.as_deref())
            }
            Expr::Cast {
                kind: CastKind::DoubleColon | CastKind::Cast,
                expr,
                data_type: DataType::BigInt(None) | DataType::Int8(None),
                format: None,
            } => match self.bind(expr)? {
                e if e.ty() == LType::Text || is_numeric(e.ty()) => Ok(LExpr::CastInt(Box::new(e))),
                e => Err(unsupported(format!("casting {} to bigint", e.ty()))),
            },
            Expr::Extract { field, syntax: ExtractSyntax::From, expr } => self.extract(field, expr),
            Expr::TypedString(typed) => temporal::bind_epoch(typed),
            Expr::Interval(interval) => temporal::bind_interval(interval),
            Expr::Function(func) => self.function(func),
            Expr::Like { expr, pattern, negated, any: false, escape_char: None } => {
                let expr = self.bind(expr)?;
                let Expr::Value(value) = pattern.as_ref() else {
                    return Err(unsupported("a non-literal LIKE pattern"));
                };
                let Value::SingleQuotedString(pattern) = &value.value else {
                    return Err(unsupported("LIKE without a text pattern"));
                };
                if !matches!(expr.ty(), LType::Text | LType::Unknown) {
                    return Err(unsupported(format!("LIKE over {}", expr.ty())));
                }
                if pattern.chars().rev().take_while(|&c| c == '\\').count() % 2 != 0 {
                    return Err(unsupported("a dangling LIKE escape"));
                }
                let test = LExpr::Like { expr: Box::new(expr), pattern: pattern.clone() };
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
        if let BinaryOperator::Arrow | BinaryOperator::LongArrow = op {
            return self.get(left, *op == BinaryOperator::LongArrow, right);
        }
        let (l, r) = (self.bind(left)?, self.bind(right)?);
        let cmp = |op| cmp(op, l.clone(), r.clone());
        let arith = match op {
            BinaryOperator::Eq => return cmp(CmpOp::Eq),
            BinaryOperator::NotEq => return cmp(CmpOp::Ne),
            BinaryOperator::Lt => return cmp(CmpOp::Lt),
            BinaryOperator::LtEq => return cmp(CmpOp::Le),
            BinaryOperator::Gt => return cmp(CmpOp::Gt),
            BinaryOperator::GtEq => return cmp(CmpOp::Ge),
            BinaryOperator::And => return logic("AND", l, r, LExpr::And),
            BinaryOperator::Or => return logic("OR", l, r, LExpr::Or),
            BinaryOperator::Plus => ArithOp::Add,
            BinaryOperator::Minus => ArithOp::Sub,
            BinaryOperator::Multiply => ArithOp::Mul,
            BinaryOperator::Divide => ArithOp::Div,
            other => return Err(unsupported(format!("the operator {other}"))),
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
        conditions: &[CaseWhen],
        otherwise: Option<&Expr>,
    ) -> Result<LExpr, SqlError> {
        let mut arms = Vec::with_capacity(conditions.len());
        let mut ty = LType::Unknown;
        for CaseWhen { condition, result } in conditions {
            let when = self.bind(condition)?;
            boolean("CASE", &when)?;
            let then = self.bind(result)?;
            ty = unify("CASE", ty, then.ty())?;
            arms.push((when, then));
        }
        let otherwise = otherwise.map(|e| self.bind(e)).transpose()?;
        if let Some(e) = &otherwise {
            ty = unify("CASE", ty, e.ty())?;
        }
        Ok(LExpr::Case { arms, otherwise: otherwise.map(Box::new), ty })
    }

    fn extract(&mut self, field: &DateTimeField, expr: &Expr) -> Result<LExpr, SqlError> {
        let expr = self.bind(expr)?;
        let field = match (field, expr.ty()) {
            (DateTimeField::Hour, LType::Timestamptz) => DateField::Hour,
            (DateTimeField::Epoch, LType::Timestamptz | LType::Interval) => DateField::Epoch,
            (field, ty) => return Err(unsupported(format!("EXTRACT({field} FROM {ty})"))),
        };
        Ok(LExpr::Extract { field, expr: Box::new(expr) })
    }

    fn in_list(&mut self, expr: &Expr, items: &[Expr]) -> Result<LExpr, SqlError> {
        // SQL row equality is a conjunction. Lowering a list of rows to
        // OR-of-AND keeps each pair together and preserves NULL under NOT IN.
        if let Expr::Tuple(fields) = expr {
            if !fields.iter().all(|field| matches!(field, Expr::Identifier(_))) {
                return Err(unsupported("row IN over non-column expressions"));
            }
            let mut rows = Vec::with_capacity(items.len());
            for item in items {
                let Expr::Tuple(values) = item else {
                    return Err(unsupported("a scalar in a row IN list"));
                };
                if fields.len() != values.len() {
                    return Err(SqlError::Syntax("Unequal row lengths in IN.".into()));
                }
                let mut tests = Vec::with_capacity(fields.len());
                for (field, value) in fields.iter().zip(values) {
                    let left = self.bind(field)?;
                    let right = self.bind(value)?;
                    tests.push(cmp(CmpOp::Eq, left, right)?);
                }
                rows.push(LExpr::And(tests));
            }
            return Ok(LExpr::Or(rows));
        }
        let expr = self.bind(expr)?;
        let list = items
            .iter()
            .map(|item| match self.bind(item)? {
                LExpr::Lit(lit) => Ok(lit),
                other => Err(unsupported(format!("IN with the item {other}"))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(lit) = list.iter().find(|lit| !is_compatible(lit.ty(), expr.ty())) {
            return Err(SqlError::Operator {
                operator: "IN".into(),
                operands: format!("{} and {}", expr.ty(), lit.ty()),
            });
        }
        Ok(LExpr::In(Box::new(expr), list))
    }

    fn function(&mut self, func: &Function) -> Result<LExpr, SqlError> {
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
            (over.is_some(), "window functions"),
            (*uses_odbc_syntax, "ODBC function syntax"),
            (!matches!(parameters, FunctionArguments::None), "parametric functions"),
            (!within_group.is_empty(), "WITHIN GROUP"),
            (filter.is_some(), "FILTER"),
            (null_treatment.is_some(), "IGNORE NULLS and RESPECT NULLS"),
        ])?;
        let FunctionArguments::List(FunctionArgumentList { duplicate_treatment, args, clauses }) =
            args
        else {
            return Err(unsupported(format!("the function call {func}")));
        };
        let args = args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(arg) => Ok(arg),
                _ => Err(unsupported("named function arguments")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let distinct = matches!(duplicate_treatment, Some(DuplicateTreatment::Distinct));
        let name = object_name(name)?;
        if !clauses.is_empty() {
            return Err(unsupported(format!("the function call {func}")));
        }
        if duplicate_treatment.is_none() {
            match (name.as_str(), args.as_slice()) {
                ("abs", [FunctionArgExpr::Expr(arg)]) => {
                    let expr = self.bind(arg)?;
                    if !expr.ty().is_integer() && expr.ty() != LType::Unknown {
                        return Err(unsupported("ABS over a non-integer"));
                    }
                    return Ok(LExpr::Abs(Box::new(expr)));
                }
                ("now", []) => {
                    return Ok(LExpr::Lit(Literal::Timestamp(super::START.get())));
                }
                // A column is safe to duplicate in the equivalent CASE expression.
                (
                    "coalesce",
                    [FunctionArgExpr::Expr(Expr::Identifier(id)), FunctionArgExpr::Expr(default)],
                ) => {
                    let value = column(self.columns, id)?;
                    let other = self.bind(default)?;
                    let ty = unify("COALESCE", value.ty(), other.ty())?;
                    let present = LExpr::IsNull { expr: Box::new(value.clone()), negated: true };
                    return Ok(LExpr::Case {
                        arms: vec![(present, value)],
                        otherwise: Some(Box::new(other)),
                        ty,
                    });
                }
                _ => {}
            }
        }
        let columns = self.columns;
        let arg = |e: &Expr| Exprs::row(columns, "aggregate function arguments").bind(e);
        let agg = match (name.as_str(), distinct, args.as_slice()) {
            ("count", false, [FunctionArgExpr::Wildcard]) => LAgg::CountStar,
            ("count", false, [FunctionArgExpr::Expr(e)]) => LAgg::Count(arg(e)?),
            ("count", true, [FunctionArgExpr::Expr(e)]) => LAgg::CountDistinct(arg(e)?),
            ("sum", false, [FunctionArgExpr::Expr(e)]) => match arg(e)? {
                e if e.ty().is_integer() => LAgg::Sum(e),
                e => return Err(unsupported(format!("sum({})", e.ty()))),
            },
            ("min", false, [FunctionArgExpr::Expr(e)]) => LAgg::Min(arg(e)?),
            ("max", false, [FunctionArgExpr::Expr(e)]) => LAgg::Max(arg(e)?),
            ("to_timestamp", false, [FunctionArgExpr::Expr(e)]) => {
                return match self.bind(e)? {
                    e if is_numeric(e.ty()) => Ok(LExpr::ToTimestamp(Box::new(e))),
                    e => Err(unsupported(format!("to_timestamp({})", e.ty()))),
                };
            }
            _ => return Err(unsupported(format!("the function call {func}"))),
        };
        self.aggregate(agg)
    }

    fn aggregate(&mut self, agg: LAgg) -> Result<LExpr, SqlError> {
        let width = self.columns.len();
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

fn is_numeric(ty: LType) -> bool {
    ty.is_integer() || ty == LType::Numeric
}

/// Whether two types compare: equal, both numeric, or one an untyped NULL.
fn is_compatible(a: LType, b: LType) -> bool {
    a == b || a == LType::Unknown || b == LType::Unknown || (is_numeric(a) && is_numeric(b))
}

/// The type of a CASE whose branches so far have type `acc` and whose next
/// branch has type `next`.
fn unify(clause: &'static str, acc: LType, next: LType) -> Result<LType, SqlError> {
    match (acc, next) {
        (LType::Unknown, ty) | (ty, LType::Unknown) => Ok(ty),
        (a, b) if a == b => Ok(a),
        (a, b) if a.is_integer() && b.is_integer() => Ok(wider(a, b)),
        (a, b) if is_numeric(a) && is_numeric(b) => Ok(LType::Numeric),
        (a, b) => {
            Err(SqlError::Operator { operator: clause.into(), operands: format!("{a} and {b}") })
        }
    }
}

/// The result of a binary operation on integers uses the wider operand.
fn wider(a: LType, b: LType) -> LType {
    if a == LType::Int || b == LType::Int {
        LType::Int
    } else if a == LType::Int4 || b == LType::Int4 {
        LType::Int4
    } else {
        LType::Int2
    }
}

fn arith_type(op: ArithOp, l: LType, r: LType) -> Option<LType> {
    use LType::{Interval, Numeric, Timestamptz, Unknown};
    match (op, l, r) {
        (_, t, Unknown) | (_, Unknown, t) if is_numeric(t) => Some(t),
        (_, a, b) if a.is_integer() && b.is_integer() => Some(wider(a, b)),
        (_, a, b) if is_numeric(a) && is_numeric(b) => Some(Numeric),
        (ArithOp::Add | ArithOp::Sub, Timestamptz, Interval)
        | (ArithOp::Add, Interval, Timestamptz) => Some(Timestamptz),
        (ArithOp::Sub, Timestamptz, Timestamptz) => Some(Interval),
        (ArithOp::Mul, Interval, n) | (ArithOp::Mul, n, Interval) if is_numeric(n) => {
            Some(Interval)
        }
        _ => None,
    }
}

/// A minus sign on a number literal is part of the literal, as Postgres reads it.
fn negate(e: LExpr) -> Result<LExpr, SqlError> {
    match e {
        LExpr::Lit(Literal::Int(n)) => n
            .checked_neg()
            .map(|n| LExpr::Lit(Literal::Int(n)))
            .ok_or_else(|| unsupported(format!("the number -{n}"))),
        e if is_numeric(e.ty()) || e.ty() == LType::Unknown => Ok(LExpr::Neg(Box::new(e))),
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

pub(super) fn column(columns: &[(String, LType)], id: &Ident) -> Result<LExpr, SqlError> {
    let name = ident_name(id);
    columns
        .iter()
        .position(|(n, _)| *n == name)
        .map(|index| LExpr::Column { index, ty: columns[index].1 })
        .ok_or(SqlError::UnknownColumn(name))
}

fn literal(value: &Value) -> Result<Literal, SqlError> {
    match value {
        Value::SingleQuotedString(s) => Ok(Literal::Text(s.clone())),
        Value::Number(n, false)
            if n.trim_start_matches('-').bytes().all(|b| b.is_ascii_digit()) =>
        {
            n.parse().map(Literal::Int).map_err(|_| SqlError::IntegerRange(LType::Int))
        }
        Value::Number(n, false) => Err(unsupported(format!("the number {n}"))),
        Value::Boolean(b) => Ok(Literal::Bool(*b)),
        Value::Null => Ok(Literal::Null),
        other => Err(unsupported(format!("the literal {other}"))),
    }
}
