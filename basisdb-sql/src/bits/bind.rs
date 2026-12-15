//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Resolve bit-string syntax to typed operations before evaluating any rows.

use sqlparser::ast::{
    BinaryOperator, CastKind, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    UnaryOperator, Value,
};

use super::{BitOp, data_type, literal};
use crate::bind::object_name;
use crate::error::{SqlError, unsupported};
use crate::logical::{LExpr, LType, Literal};

fn node(op: BitOp, args: Vec<LExpr>) -> LExpr {
    LExpr::Bit { op, args }
}

fn is_bit(ty: LType) -> bool {
    matches!(ty, LType::Bit(_) | LType::VarBit(_))
}

/// Inspect only the outer syntax before invoking the binder. Binding a child
/// can append an aggregate slot, so no child may be bound speculatively.
pub(crate) fn bind(
    expr: &Expr,
    mut child: impl FnMut(&Expr) -> Result<LExpr, SqlError>,
) -> Option<Result<LExpr, SqlError>> {
    let (op, operands): (_, Vec<&Expr>) = match expr {
        Expr::Value(v) => {
            return literal(&v.value).map(|value| {
                Ok(LExpr::Typed { value: Literal::Text(value?), ty: LType::Bit(None) })
            });
        }
        Expr::TypedString(s) if !s.uses_odbc_syntax => {
            let ty = data_type(&s.data_type)?;
            let Value::SingleQuotedString(text) = &s.value.value else { return None };
            return Some(
                ty.map_err(SqlError::from)
                    .map(|ty| node(BitOp::Cast(ty), vec![LExpr::Lit(Literal::Text(text.clone()))])),
            );
        }
        Expr::Cast {
            kind: CastKind::DoubleColon | CastKind::Cast,
            expr: inner,
            data_type: ty,
            format: None,
        } => {
            let ty = data_type(ty)?;
            return Some(
                ty.map_err(SqlError::from)
                    .and_then(|ty| check(BitOp::Cast(ty), vec![child(inner)?])),
            );
        }
        Expr::UnaryOp { op: UnaryOperator::BitwiseNot, expr } => (BitOp::Not, vec![expr]),
        Expr::BinaryOp { left, op, right } => (binary(op)?, vec![left, right]),
        Expr::Position { expr, r#in } => (BitOp::Position, vec![expr, r#in]),
        Expr::Substring { expr, substring_from: Some(start), substring_for, .. } => {
            let mut args = vec![expr.as_ref(), start.as_ref()];
            args.extend(substring_for.as_deref());
            (BitOp::Substring, args)
        }
        Expr::Overlay { expr, overlay_what, overlay_from, overlay_for } => {
            let mut args = vec![expr.as_ref(), overlay_what.as_ref(), overlay_from.as_ref()];
            args.extend(overlay_for.as_deref());
            (BitOp::Overlay, args)
        }
        Expr::Function(func) => function(func)?,
        _ => return None,
    };
    let args: Result<Vec<_>, _> = operands.into_iter().map(child).collect();
    Some(args.and_then(|args| check(op, args)))
}

fn binary(op: &BinaryOperator) -> Option<BitOp> {
    match op {
        BinaryOperator::StringConcat => Some(BitOp::Concat),
        BinaryOperator::BitwiseAnd => Some(BitOp::And),
        BinaryOperator::BitwiseOr => Some(BitOp::Or),
        BinaryOperator::PGBitwiseXor => Some(BitOp::Xor),
        BinaryOperator::PGBitwiseShiftLeft => Some(BitOp::ShiftLeft),
        BinaryOperator::PGBitwiseShiftRight => Some(BitOp::ShiftRight),
        _ => None,
    }
}

fn function(func: &Function) -> Option<(BitOp, Vec<&Expr>)> {
    let op = match object_name(&func.name).ok()?.as_str() {
        "bit_count" => BitOp::Count,
        "get_bit" => BitOp::Get,
        "set_bit" => BitOp::Set,
        "length" | "bit_length" => BitOp::Length,
        "repeat" => BitOp::Repeat,
        _ => return None,
    };
    let FunctionArguments::List(list) = &func.args else { return None };
    if func.over.is_some()
        || func.uses_odbc_syntax
        || func.filter.is_some()
        || func.null_treatment.is_some()
        || !func.within_group.is_empty()
        || !matches!(func.parameters, FunctionArguments::None)
        || list.duplicate_treatment.is_some()
        || !list.clauses.is_empty()
    {
        return None;
    }
    let positional = list.args.iter().map(|arg| match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    });
    Some((op, positional.collect::<Option<_>>()?))
}

fn integer_type(op: BitOp, args: &[LExpr]) -> Option<LType> {
    match (op, args) {
        (BitOp::Not, [arg]) if arg.ty().is_integer() => Some(arg.ty()),
        (BitOp::ShiftLeft | BitOp::ShiftRight, [left, right])
            if left.ty().is_integer()
                && matches!(right.ty(), LType::Int2 | LType::Int4 | LType::Unknown) =>
        {
            Some(left.ty())
        }
        (BitOp::And | BitOp::Or | BitOp::Xor, [left, right])
            if left.ty().is_integer() && right.ty().is_integer() =>
        {
            Some(left.ty().wider(right.ty()))
        }
        _ => None,
    }
}

fn check(op: BitOp, mut args: Vec<LExpr>) -> Result<LExpr, SqlError> {
    let numeric = |e: &LExpr| e.ty().is_integer() || e.ty() == LType::Unknown;
    let bits = |e: &LExpr| is_bit(e.ty()) || e.ty() == LType::Unknown;
    if op == BitOp::Substring
        && let [value, rest @ ..] = args.as_slice()
        && value.ty() == LType::Text
        && (1..=2).contains(&rest.len())
        && rest.iter().all(numeric)
    {
        let function = crate::logical::Function::Catalog(crate::catalog::pg::Builtin::Substr);
        return Ok(LExpr::Call { function, args });
    }
    if let Some(ty) = integer_type(op, &args) {
        let function = crate::logical::Function::IntegerBits { op, ty };
        return Ok(LExpr::Call { function, args });
    }
    if op == BitOp::Concat && !args.iter().any(|arg| is_bit(arg.ty())) {
        if !args.iter().any(|arg| arg.ty() == LType::Text) {
            return Err(unsupported("concatenation without a string operand"));
        }
        return Ok(LExpr::Call { function: crate::logical::Function::Concat, args });
    }
    // Untyped strings can resolve to a bit input only in a bit context.
    if args.iter().any(|e| is_bit(e.ty()))
        && matches!(
            op,
            BitOp::And | BitOp::Or | BitOp::Xor | BitOp::Concat | BitOp::Position | BitOp::Overlay
        )
    {
        for e in args.iter_mut().take(2) {
            if let LExpr::Lit(Literal::Text(text)) = e {
                let bits = super::input(text, LType::Bit(None))?;
                *e = LExpr::Typed { value: Literal::Text(bits), ty: LType::Bit(None) };
            }
        }
    }
    let valid = match (op, args.as_slice()) {
        (BitOp::Cast(ty), [value]) => {
            bits(value)
                || value.ty() == LType::Text
                || matches!(ty, LType::Bit(Some(_))) && numeric(value)
        }
        (BitOp::Repeat, [value, n]) => {
            matches!(value.ty(), LType::Text | LType::Unknown) && numeric(n)
        }
        (BitOp::Length | BitOp::Count | BitOp::Not, [value]) => bits(value),
        (BitOp::Concat | BitOp::And | BitOp::Or | BitOp::Xor | BitOp::Position, [l, r]) => {
            bits(l) && bits(r)
        }
        (BitOp::Get | BitOp::ShiftLeft | BitOp::ShiftRight, [value, n]) => {
            bits(value) && numeric(n)
        }
        (BitOp::Substring, [value, start, count @ ..]) => {
            bits(value) && numeric(start) && count.iter().all(numeric)
        }
        (BitOp::Set, [value, pos, bit]) => bits(value) && numeric(pos) && numeric(bit),
        (BitOp::Overlay, [value, what, start, count @ ..]) => {
            bits(value) && bits(what) && numeric(start) && count.iter().all(numeric)
        }
        _ => false,
    };
    if !valid {
        return Err(unsupported(format!("these arguments to {op:?}")));
    }
    Ok(node(op, args))
}
