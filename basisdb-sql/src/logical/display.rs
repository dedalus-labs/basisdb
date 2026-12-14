//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use super::{ArithOp, CmpOp, DateField, LAgg, LExpr, LType, Literal};
use std::fmt;

impl fmt::Display for LType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Json => "json",
            Self::Text => "text",
            Self::Bytea => "bytea",
            Self::Timestamp => "timestamp without time zone",
            Self::Int => "bigint",
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Numeric => "numeric",
            Self::Bool => "boolean",
            Self::Timestamptz => "timestamp with time zone",
            Self::Interval => "interval",
            Self::Unknown => "unknown",
        })
    }
}

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(s) => write!(f, "'{}'", s.replace('\'', "''")),
            Self::Int(n) => write!(f, "{n}"),
            Self::Timestamp(us) => write!(f, "timestamp_micros({us})"),
            Self::Bytes(bytes) => write!(f, "'\\x{}'", hex::encode(bytes)),
            Self::Bool(b) => f.write_str(if *b { "TRUE" } else { "FALSE" }),
            Self::Null => f.write_str("NULL"),
        }
    }
}

impl fmt::Display for CmpOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Eq => "=",
            Self::Ne => "<>",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
        })
    }
}

fn join(f: &mut fmt::Formatter<'_>, items: &[LExpr], separator: &str) -> fmt::Result {
    let items: Vec<String> = items.iter().map(ToString::to_string).collect();
    f.write_str(&items.join(separator))
}

impl fmt::Display for LExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capture { depth, index, .. } => write!(f, "outer({depth}, {index})"),
            Self::Scalar { .. } => f.write_str("(subquery)"),
            Self::Exists(_) => f.write_str("EXISTS (subquery)"),
            Self::Member { expr, .. } => write!(f, "{expr} IN (subquery)"),
            Self::Column { index, .. } => write!(f, "${index}"),
            Self::Get { base, key, text } => {
                write!(
                    f,
                    "{base} {} {}",
                    if *text { "->>" } else { "->" },
                    Literal::Text(key.clone())
                )
            }
            Self::Abs(e) => write!(f, "abs({e})"),
            Self::Between { expr, low, high } => write!(f, "({expr} BETWEEN {low} AND {high})"),
            Self::Lit(lit) => write!(f, "{lit}"),
            Self::Epoch => f.write_str("TIMESTAMP WITH TIME ZONE 'epoch'"),
            Self::IntervalMicros(n) => write!(f, "INTERVAL '{n} microseconds'"),
            Self::CastInt(e) => write!(f, "({e})::BIGINT"),
            Self::Arith { op, left, right, .. } => {
                let op = match op {
                    ArithOp::Add => "+",
                    ArithOp::Sub => "-",
                    ArithOp::Mul => "*",
                    ArithOp::Div => "/",
                };
                write!(f, "({left} {op} {right})")
            }
            Self::Neg(e) => write!(f, "(-{e})"),
            Self::Cmp { op, left, right } => write!(f, "{left} {op} {right}"),
            Self::And(items) => join(f, items, " AND "),
            Self::Or(items) => {
                f.write_str("(")?;
                join(f, items, " OR ")?;
                f.write_str(")")
            }
            Self::Not(e) => write!(f, "NOT ({e})"),
            Self::IsNull { expr, negated } => {
                write!(f, "{expr} IS {}NULL", if *negated { "NOT " } else { "" })
            }
            Self::Like { expr, pattern } => {
                write!(f, "{expr} LIKE {}", Literal::Text(pattern.clone()))
            }
            Self::In(e, list) => {
                let list: Vec<String> = list.iter().map(ToString::to_string).collect();
                write!(f, "{e} IN ({})", list.join(", "))
            }
            Self::Coalesce { items, .. } => {
                f.write_str("COALESCE(")?;
                join(f, items, ", ")?;
                f.write_str(")")
            }
            Self::Case { operand, arms, otherwise, .. } => {
                f.write_str("CASE")?;
                if let Some(e) = operand {
                    write!(f, " {e}")?;
                }
                for (when, then) in arms {
                    write!(f, " WHEN {when} THEN {then}")?;
                }
                if let Some(e) = otherwise {
                    write!(f, " ELSE {e}")?;
                }
                f.write_str(" END")
            }
            Self::ToTimestamp(e) => write!(f, "TO_TIMESTAMP({e})"),
            Self::Extract { field, expr } => {
                let field = match field {
                    DateField::Hour => "HOUR",
                    DateField::Epoch => "EPOCH",
                };
                write!(f, "EXTRACT({field} FROM {expr})")
            }
        }
    }
}

impl fmt::Display for LAgg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CountStar => f.write_str("COUNT(*)"),
            Self::Count(e) => write!(f, "COUNT({e})"),
            Self::CountDistinct(e) => write!(f, "COUNT(DISTINCT {e})"),
            Self::Avg(e) => write!(f, "AVG({e})"),
            Self::Sum(e) => write!(f, "SUM({e})"),
            Self::Min(e) => write!(f, "MIN({e})"),
            Self::Max(e) => write!(f, "MAX({e})"),
        }
    }
}
