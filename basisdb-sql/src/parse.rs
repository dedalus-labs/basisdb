//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Token-level PostgreSQL syntax normalization before building the SQL AST.

use sqlparser::ast::Statement;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::SqlError;
pub(crate) fn parse(sql: &str) -> Result<Vec<Statement>, SqlError> {
    parse_sql(sql).map(|(statements, _)| statements)
}

/// Concurrent indexes must run alone, outside explicit or implicit blocks.
pub(crate) fn parse_wire(sql: &str, in_transaction: bool) -> Result<Vec<Statement>, SqlError> {
    let (statements, concurrent_drop) = parse_sql(sql)?;
    if (in_transaction || statements.len() > 1)
        && (concurrent_drop
            || statements
                .iter()
                .any(|s| matches!(s, Statement::CreateIndex(index) if index.concurrently)))
    {
        return Err(crate::error::unsupported("concurrent index DDL inside a transaction"));
    }
    Ok(statements)
}

/// sqlparser recognizes CONCURRENTLY on CREATE INDEX but lacks it on DROP.
/// Normalize only the three opening keywords, preserving literals, quoted
/// identifiers, comments and source positions.
fn parse_sql(sql: &str) -> Result<(Vec<Statement>, bool), SqlError> {
    let dialect = PostgreSqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| SqlError::Syntax(e.to_string()))?;
    let mut concurrent_drop = false;
    let mut expected = Keyword::DROP;
    tokens.retain(|t| {
        expected = match &t.token {
            Token::Whitespace(_) => return true,
            Token::SemiColon => Keyword::DROP,
            Token::Word(word) if word.keyword == expected => match expected {
                Keyword::DROP => Keyword::INDEX,
                Keyword::INDEX => Keyword::CONCURRENTLY,
                Keyword::CONCURRENTLY => {
                    concurrent_drop = true;
                    expected = Keyword::NoKeyword;
                    return false;
                }
                _ => Keyword::NoKeyword,
            },
            _ => Keyword::NoKeyword,
        };
        true
    });
    let mut normalized = normalize_keywords(tokens);
    normalize_equality(&mut normalized);
    normalize_precision(&mut normalized);
    normalize_time_zone(&mut normalized);
    // A nested predicate group consumes multiple parser frames.
    Parser::new(&dialect)
        .with_recursion_limit(96)
        .with_tokens_with_locations(normalized)
        .parse_statements()
        .map(|statements| (statements, concurrent_drop))
        .map_err(|e| SqlError::Syntax(e.to_string()))
}
/// sqlparser accepts an OPERATOR expression but refuses it before ANY.
/// Resolve the built-in equality token, retaining all other operators.
fn normalize_equality(tokens: &mut [sqlparser::tokenizer::TokenWithSpan]) {
    use sqlparser::tokenizer::Whitespace;
    let mut indices = [0usize; 6];
    let mut count = 0;
    for i in 0..tokens.len() {
        if matches!(tokens[i].token, Token::Whitespace(_)) {
            continue;
        }
        let expected = match count {
            0 => matches!(&tokens[i].token,Token::Word(w) if w.keyword==Keyword::OPERATOR),
            1 => tokens[i].token == Token::LParen,
            2 => {
                matches!(&tokens[i].token,Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("pg_catalog"))
            }
            3 => tokens[i].token == Token::Period,
            4 => tokens[i].token == Token::Eq,
            _ => tokens[i].token == Token::RParen,
        };
        if !expected {
            count = 0;
            continue;
        }
        indices[count] = i;
        count += 1;
        if count == indices.len() {
            for pos in indices {
                if pos != indices[4] {
                    tokens[pos].token = Token::Whitespace(Whitespace::Space);
                }
            }
            count = 0;
        }
    }
}

fn normalize_keywords(
    tokens: Vec<sqlparser::tokenizer::TokenWithSpan>,
) -> Vec<sqlparser::tokenizer::TokenWithSpan> {
    // TABLE is the standard shorthand for a wildcard scan. Expand only
    // a statement's first token, so CREATE TABLE and literals are untouched.
    let mut first = true;
    let mut normalized = Vec::with_capacity(tokens.len());
    let mut after_at = false;
    for token in tokens {
        // The parser understands AT TIME ZONE but does not expose the SQL
        // AT LOCAL spelling. Keep the session zone dynamic across executions.
        if after_at && matches!(&token.token,Token::Word(w) if w.keyword==Keyword::LOCAL) {
            for item in [
                Token::make_keyword("TIME"),
                Token::make_keyword("ZONE"),
                Token::make_keyword("current_setting"),
                Token::LParen,
                Token::SingleQuotedString("TimeZone".to_owned()),
                Token::RParen,
            ] {
                normalized.push(sqlparser::tokenizer::TokenWithSpan::new(item, token.span));
            }
            after_at = false;
            continue;
        }
        if !matches!(token.token, Token::Whitespace(_)) {
            after_at = matches!(&token.token,Token::Word(w) if w.keyword==Keyword::AT);
        }
        if first && matches!(&token.token,Token::Word(w) if w.keyword == Keyword::TABLE) {
            for keyword in [Token::make_keyword("SELECT"), Token::Mul, Token::make_keyword("FROM")]
            {
                normalized.push(sqlparser::tokenizer::TokenWithSpan::new(keyword, token.span));
            }
            first = false;
            continue;
        }
        if !matches!(token.token, Token::Whitespace(_)) {
            first = matches!(token.token, Token::SemiColon);
        }
        normalized.push(token);
    }
    normalized
}

/// RESET expects a single configuration identifier. PostgreSQL also
/// accepts TIME ZONE as two keywords in RESET and SHOW. Only normalize
/// complete commands, retaining the positions of all other tokens.
fn normalize_time_zone(tokens: &mut [sqlparser::tokenizer::TokenWithSpan]) {
    use sqlparser::tokenizer::Whitespace;
    for statement in tokens.split_mut(|token| token.token == Token::SemiColon) {
        let mut parts = statement.iter_mut().filter(|t| !matches!(t.token, Token::Whitespace(_)));
        if let (Some(verb), Some(time), Some(zone), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
            && matches!(&verb.token, Token::Word(w) if matches!(w.keyword,Keyword::RESET | Keyword::SHOW))
            && matches!(&time.token, Token::Word(w) if w.keyword == Keyword::TIME)
            && matches!(&zone.token, Token::Word(w) if w.keyword == Keyword::ZONE)
        {
            time.token = Token::make_keyword("TIMEZONE");
            zone.token = Token::Whitespace(Whitespace::Space);
        }
    }
}

/// sqlparser drops the precision in INTERVAL(p) 'literal'. Use the
/// equivalent trailing SECOND(p) form which retains it in the AST.
fn normalize_precision(tokens: &mut Vec<sqlparser::tokenizer::TokenWithSpan>) {
    use sqlparser::tokenizer::TokenWithSpan;
    let mut i = 0;
    while i < tokens.len() {
        if matches!(&tokens[i].token,Token::Word(w) if w.keyword==Keyword::INTERVAL) {
            let mut part = tokens
                .iter()
                .enumerate()
                .skip(i + 1)
                .filter(|(_, t)| !matches!(t.token, Token::Whitespace(_)));
            if let (Some((_, a)), Some((_, n)), Some((_, b)), Some((end, s))) =
                (part.next(), part.next(), part.next(), part.next())
                && matches!(
                    (&a.token, &n.token, &b.token, &s.token),
                    (Token::LParen, Token::Number(..), Token::RParen, Token::SingleQuotedString(_))
                )
            {
                let second = TokenWithSpan::new(Token::make_keyword("SECOND"), s.span);
                let suffix = [s.clone(), second, a.clone(), n.clone(), b.clone()];
                tokens.splice(i + 1..=end, suffix);
                i += 5;
            }
        }
        i += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::parse_wire;

    #[test]
    fn timezone_alias_is_an_entire_statement() {
        let commands = parse_wire("RESET /* keep */ TIME ZONE; SHOW TIME ZONE", false);
        assert!(commands.is_ok_and(|items| {
            let rendered: Vec<_> = items.iter().map(ToString::to_string).collect();
            rendered == ["RESET TIMEZONE", "SHOW TIMEZONE"]
        }));
        assert!(parse_wire("RESET TIME ZONE WITH trailing", false).is_err());
        assert!(parse_wire("SELECT 'RESET TIME ZONE'", false).is_ok());
    }

    #[test]
    fn require_autocommit_for_concurrent_ddl() {
        for sql in [
            "DROP /* retained */ INDEX CONCURRENTLY IF EXISTS rev",
            "CREATE INDEX CONCURRENTLY rev ON t (id)",
        ] {
            assert!(parse_wire(sql, false).is_ok());
            assert!(parse_wire(sql, true).is_err());
            assert!(parse_wire(&format!("BEGIN; {sql}"), false).is_err());
        }
        assert!(parse_wire(r#"DROP INDEX "concurrently""#, true).is_ok());
        assert!(parse_wire("SELECT 'DROP INDEX CONCURRENTLY a;'", true).is_ok());
    }
}
