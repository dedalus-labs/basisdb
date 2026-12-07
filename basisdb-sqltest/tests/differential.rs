//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! BasisDB's SQL against SQLite, statement by statement.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_sqltest::engine::{InProcess, Sqlite};
use basisdb_sqltest::generate::Source;
use basisdb_sqltest::{Verdict, check};
use hegel::TestCase;
use hegel::generators as gs;

/// The property test's draws as the generator's choices, so a failure
/// shrinks to the shortest statement stream that shows it.
struct Draws<'a>(&'a TestCase);

impl Source for Draws<'_> {
    fn below(&mut self, n: usize) -> usize {
        self.0.draw(gs::integers::<usize>().min_value(0).max_value(n - 1))
    }
}

const STEPS: usize = 60;

/// Invariant: every statement the generator writes gives the same rows,
/// row counts and error class on BasisDB as on SQLite.
/// Witness: 60 statements per case over up to three tables, mixing DDL,
/// inserts that collide on keys and NOT NULL columns, updates and deletes
/// with and without a pinned primary key, and grouped and ordered queries.
#[hegel::test]
fn sql_matches_sqlite(tc: TestCase) {
    let mut basisdb = InProcess::new().expect("a runtime starts");
    let mut sqlite = Sqlite::new().expect("SQLite opens in memory");
    match check(&mut basisdb, &mut sqlite, &mut Draws(&tc), "t", STEPS) {
        Verdict::Agree { .. } => {}
        verdict => panic!("{verdict:#?}"),
    }
}

#[test]
fn composite_and_keyless_tables_match_sqlite() {
    use basisdb_sqltest::engine::{Engine, agree};
    use basisdb_sqltest::generate::{Column, Kind, Stmt, Table, Ty};

    let mut basisdb = InProcess::new().expect("a runtime starts");
    let mut sqlite = Sqlite::new().expect("SQLite opens in memory");
    let column = |name: &str, ty, not_null| Column { name: name.into(), ty, not_null };
    for (sql, kind) in [
        (
            "CREATE TABLE pairs (a BIGINT, b TEXT, PRIMARY KEY(a, b))",
            Kind::Create(Table {
                name: "pairs".into(),
                columns: vec![column("a", Ty::Int, true), column("b", Ty::Text, true)],
            }),
        ),
        ("INSERT INTO pairs VALUES (1, 'x'), (1, 'y')", Kind::Write),
        ("INSERT INTO pairs VALUES (1, 'x')", Kind::Write),
        (
            "SELECT a, b FROM pairs WHERE a = 1 ORDER BY b",
            Kind::Query { types: vec![Ty::Int, Ty::Text], ordered: true },
        ),
        (
            "CREATE TABLE keyless (a BIGINT)",
            Kind::Create(Table {
                name: "keyless".into(),
                columns: vec![column("a", Ty::Int, false)],
            }),
        ),
        ("INSERT INTO keyless VALUES (1), (1), (NULL)", Kind::Write),
        ("UPDATE keyless SET a = 2 WHERE a = 1", Kind::Write),
        (
            "SELECT a FROM keyless ORDER BY a NULLS LAST",
            Kind::Query { types: vec![Ty::Int], ordered: true },
        ),
    ] {
        let stmt = Stmt { postgres: sql.to_owned(), sqlite: sql.to_owned(), kind };
        let expected = sqlite.run(&stmt);
        let actual = basisdb.run(&stmt);
        assert!(agree(&actual, &expected, true), "{sql}: got {actual:?}, expected {expected:?}");
    }
}
