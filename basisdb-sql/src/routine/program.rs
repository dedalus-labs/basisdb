//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A straight-line PL/pgSQL block. Expressions are bound once against a
//! numbered frame. EXECUTE gets a fresh, empty frame and a scalar parser,
//! never the session command dispatcher or a storage handle.

use basisdb_mvcc::Value;
use sqlparser::{
    ast::{Expr, Value as Literal, visit_expressions},
    dialect::PostgreSqlDialect,
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Token, Tokenizer},
};
use std::ops::ControlFlow;

use crate::error::unsupported;
use crate::logical::{LExpr, LType};
use crate::rows::{self, RowError};
use crate::{SqlError, bind};

#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub(super) arity: usize,
    slots: usize,
    assignments: Vec<(usize, Command)>,
    result: LExpr,
    handler: Option<LExpr>,
}

/// Literal commands are checked and bound at CREATE. Runtime SQL passes
/// through the very same grammar after its expression produces the text.
#[derive(Debug, Clone, PartialEq)]
enum Command {
    Scalar(LExpr),
    Dynamic(LExpr),
}

impl Command {
    fn compile(source: LExpr) -> Result<Self, SqlError> {
        match source {
            LExpr::Lit(crate::logical::Literal::Text(sql))
            | LExpr::Typed { value: crate::logical::Literal::Text(sql), .. } => {
                closed(&sql).map(Self::Scalar)
            }
            expression if matches!(expression.ty(), LType::Text | LType::Unknown) => {
                Ok(Self::Dynamic(expression))
            }
            _ => Err(unsupported("EXECUTE of a non-text expression")),
        }
    }

    fn execute(&self, frame: &[Value]) -> Result<Value, RowError> {
        match self {
            Self::Scalar(expr) => evaluate(expr, &[]),
            Self::Dynamic(command) => {
                let Value::Str(sql) = rows::eval(command, frame)? else {
                    return Err(SqlError::from(super::Error::NullCommand).into());
                };
                evaluate(&closed(&sql)?, &[])
            }
        }
    }
}

impl From<ParserError> for SqlError {
    fn from(value: ParserError) -> Self {
        Self::Syntax(value.to_string())
    }
}

fn parser(source: &str) -> Result<Parser<'static>, SqlError> {
    const DIALECT: PostgreSqlDialect = PostgreSqlDialect {};
    if source.len() > 16 * 1024 {
        return Err(unsupported("routine SQL over 16 KiB"));
    }
    let tokens = Tokenizer::new(&DIALECT, source)
        .tokenize_with_location()
        .map_err(|error| SqlError::Syntax(error.to_string()))?;
    // Bound left-deep expressions too; those cost little parser recursion.
    if tokens.len() > 256 {
        return Err(unsupported("routine SQL over 256 tokens"));
    }
    Ok(Parser::new(&DIALECT).with_recursion_limit(32).with_tokens_with_locations(tokens))
}

fn scalar(parser: &mut Parser<'_>, frame: Option<&[String]>) -> Result<LExpr, SqlError> {
    let expression = parser.parse_expr()?;
    let status = visit_expressions(&expression, |e| match e {
        Expr::Value(v) if matches!(v.value, Literal::Placeholder(_)) => ControlFlow::Break(()),
        Expr::Identifier(_) if frame.is_some() => ControlFlow::Continue(()),
        Expr::Value(_)
        | Expr::TypedString(_)
        | Expr::Interval(_)
        | Expr::Nested(_)
        | Expr::Cast { .. }
        | Expr::UnaryOp { .. }
        | Expr::BinaryOp { .. } => ControlFlow::Continue(()),
        Expr::Function(f)
            if frame.is_some() && bind::object_name(&f.name).as_deref() == Ok("format") =>
        {
            ControlFlow::Continue(())
        }
        _ => ControlFlow::Break(()),
    });
    if status.is_break() {
        return Err(unsupported("non-scalar or external routine expression"));
    }
    bind::routine_scalar(&expression, frame.unwrap_or_default())
}

fn returning(parser: &mut Parser<'_>, frame: &[String]) -> Result<LExpr, SqlError> {
    parser.expect_keyword(Keyword::RETURN)?;
    let expr = scalar(parser, Some(frame))?;
    parser.expect_token(&Token::SemiColon)?;
    Ok(expr)
}

fn finish(parser: &mut Parser<'_>) -> Result<(), SqlError> {
    let _ = parser.consume_token(&Token::SemiColon);
    parser.expect_token(&Token::EOF)?;
    Ok(())
}

fn closed(sql: &str) -> Result<LExpr, SqlError> {
    let mut parser = parser(sql)?;
    parser.expect_keyword(Keyword::SELECT)?;
    let expr = scalar(&mut parser, None)?;
    finish(&mut parser)?;
    Ok(expr)
}

fn evaluate(expr: &LExpr, frame: &[Value]) -> Result<Value, RowError> {
    let value = rows::eval(expr, frame)?;
    if value == Value::Null {
        return Ok(value);
    }
    Ok(Value::Str(super::format::text(&value, expr.ty())?))
}

impl Program {
    pub(super) fn compile(mut names: Vec<String>, source: &str) -> Result<Self, SqlError> {
        let arity = names.len();
        let mut parser = parser(source)?;
        if parser.parse_keyword(Keyword::DECLARE) {
            while !parser.parse_keyword(Keyword::BEGIN) {
                names.push(bind::ident_name(&parser.parse_identifier()?));
                parser.expect_keyword(Keyword::TEXT)?;
                parser.expect_token(&Token::SemiColon)?;
            }
        } else {
            parser.expect_keyword(Keyword::BEGIN)?;
        }
        for (i, name) in names.iter().enumerate() {
            if name == "sqlerrm" || names[..i].contains(name) {
                return Err(SqlError::Syntax(format!("duplicate or reserved variable {name}")));
            }
        }
        let mut assignments = vec![];
        while parser.parse_keyword(Keyword::EXECUTE) {
            let source = Command::compile(scalar(&mut parser, Some(&names))?)?;
            parser.expect_keyword(Keyword::INTO)?;
            let target = bind::ident_name(&parser.parse_identifier()?);
            let slot = names
                .iter()
                .position(|name| *name == target)
                .ok_or(SqlError::UnknownColumn(target))?;
            parser.expect_token(&Token::SemiColon)?;
            assignments.push((slot, source));
        }
        let result = returning(&mut parser, &names)?;
        let slots = names.len();
        let handler = if parser.parse_keyword(Keyword::EXCEPTION) {
            parser.expect_keyword(Keyword::WHEN)?;
            if bind::ident_name(&parser.parse_identifier()?) != "others" {
                return Err(unsupported("this routine exception condition"));
            }
            parser.expect_keyword(Keyword::THEN)?;
            names.push("sqlerrm".to_owned());
            Some(returning(&mut parser, &names)?)
        } else {
            None
        };
        parser.expect_keyword(Keyword::END)?;
        finish(&mut parser)?;
        Ok(Self { arity, slots, assignments, result, handler })
    }

    pub(crate) fn invoke(&self, args: &[Value]) -> Result<Value, RowError> {
        if args.len() != self.arity {
            return Err(RowError::Corrupt("routine arity".into()));
        }
        let mut frame = args.to_vec();
        frame.resize(self.slots, Value::Null);
        match self.run(&mut frame) {
            // Only data exceptions can be handled. Unsupported operations,
            // invalid SQL and resource errors always reach the caller.
            Err(error) if error.sqlstate().starts_with("22") => {
                let Some(handler) = &self.handler else { return Err(error) };
                frame.push(Value::Str(error.to_string()));
                evaluate(handler, &frame)
            }
            result => result,
        }
    }

    fn run(&self, frame: &mut [Value]) -> Result<Value, RowError> {
        for (slot, command) in &self.assignments {
            frame[*slot] = command.execute(frame)?;
        }
        evaluate(&self.result, frame)
    }
}
