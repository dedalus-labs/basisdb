//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Convert syntax locations into PostgreSQL wire diagnostics.

use pgwire::error::ErrorInfo;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

use super::{Error, RowError, ServeError};
use crate::SqlError;

pub(super) fn info(error: &ServeError, query: &str) -> ErrorInfo {
    let mut info = ErrorInfo::new("ERROR".into(), error.sqlstate().into(), error.to_string());
    if let ServeError::Rows(RowError::UniqueIndex { table, name, columns, values }) = error {
        info.table = Some(table.clone());
        info.constraint = Some(name.clone());
        info.detail = Some(format!("Key ({columns})=({values}) already exists."));
    }
    if matches!(
        error,
        ServeError::Rows(RowError::Interval(crate::interval::IntervalError::WeekTruncation(_)))
    ) {
        info.detail = Some("Months usually have fractional weeks.".into());
    }
    let (ServeError::Sql(Error::Sql(cause)) | ServeError::Rows(RowError::Input(cause))) = error
    else {
        return info;
    };
    let mut cause = cause;
    while let SqlError::Located { source, at } = cause {
        let location = match source.as_ref() {
            SqlError::AmbiguousOperator(_) | SqlError::MissingOperator(_) => operator(query, *at),
            SqlError::InvalidCast { .. } => cast_location(query, *at),
            SqlError::MissingUnary { .. } => prefix_operator(query, *at),
            _ => Some(*at),
        };
        info.position = location.and_then(|loc| position(query, loc)).map(|pos| pos.to_string());
        cause = source;
    }
    if matches!(cause, SqlError::InfiniteUuidShift) {
        info.detail = Some("UUID version 7 does not support infinite intervals.".into());
    }
    if matches!(cause, SqlError::UuidTimestamp) {
        info.detail = Some(
            "UUID version 7 supports timestamps from 1970-01-01 to approximately year 10889."
                .into(),
        );
    }
    if let SqlError::UuidLength(n) = cause {
        info.detail = Some(format!("Expected 16 bytes, got {n}."));
    }
    if let SqlError::Temporal(error) = cause {
        info.hint = error.hint().map(ToOwned::to_owned);
    }
    if matches!(cause, SqlError::MissingUnary { .. }) {
        info.detail = Some("No operator of that name accepts the given argument type.".into());
        info.hint = Some("You might need to add an explicit type cast.".into());
        return info;
    }
    let detail = match cause {
        SqlError::AmbiguousOperator(_) => "Could not choose a best candidate operator.",
        SqlError::MissingOperator(_) => {
            "No operator of that name accepts the given argument types."
        }
        _ => return info,
    };
    info.detail = Some(detail.into());
    info.hint = Some("You might need to add explicit type casts.".into());
    info
}

/// Prefix operators precede their operand, possibly separated by comments.
fn prefix_operator(query: &str, operand: Location) -> Option<Location> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, query).tokenize_with_location().ok()?;
    tokens
        .into_iter()
        .rev()
        .find(|t| t.span.end <= operand && matches!(t.token, Token::Plus | Token::Minus))
        .map(|t| t.span.start)
}

/// Typed literals expose the span of the string token. A failed CAST
/// points to the enclosing keyword, which the AST does not retain.
fn cast_location(query: &str, operand: Location) -> Option<Location> {
    use sqlparser::keywords::Keyword;
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, query).tokenize_with_location().ok()?;
    let mut before = tokens
        .iter()
        .rev()
        .filter(|t| t.span.start < operand && !matches!(t.token, Token::Whitespace(_)));
    let boundary = before.find(|t| {
        matches!(t.token, Token::LParen | Token::RParen | Token::Comma | Token::SemiColon)
    });
    if boundary.is_some_and(|t| t.token == Token::LParen)
        && let Some(token) = before.next()
        && matches!(&token.token, Token::Word(w) if w.keyword == Keyword::CAST)
    {
        return Some(token.span.start);
    }
    Some(operand)
}

/// Binary expressions omit the operator span. Only an error needs a second
/// lexical pass to skip whitespace and comments after the left operand.
fn operator(query: &str, after: Location) -> Option<Location> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, query).tokenize_with_location().ok()?;
    tokens
        .into_iter()
        .find(|t| t.span.start >= after && !matches!(t.token, Token::Whitespace(_)))
        .map(|t| t.span.start)
}

/// The position field counts characters from one, including prior newlines.
fn position(query: &str, at: Location) -> Option<usize> {
    let mut lines = query.split_inclusive('\n');
    let mut offset = 0;
    for _ in 1..at.line {
        offset += lines.next()?.chars().count();
    }
    let column = usize::try_from(at.column).ok()?;
    (at.line > 0 && column > 0 && column <= lines.next()?.chars().count() + 1)
        .then_some(offset + column)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operator_position_skips_comments_and_line_breaks() {
        let query = "SELECT t /* + */\n    + t";
        assert_eq!(operator(query, Location::new(1, 9)), Some(Location::new(2, 5)));
    }

    #[test]
    fn position_counts_multibyte_characters_once() {
        assert_eq!(position("é\n  字", Location::new(2, 3)), Some(5));
        assert_eq!(position("x", Location::empty()), None);
    }
}
