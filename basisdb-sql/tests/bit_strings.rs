//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Fixed and varying strings share one digit order and distinct assignment rules.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value::{self, Int, Null, Str};
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let statements = basisdb_sql::parse(sql).expect(sql);
    execute(db, &statements[0]).await
}

async fn rows(db: &Memory, sql: &str) -> Vec<Vec<Value>> {
    let Output::Rows { rows, .. } = run(db, sql).await.expect(sql) else {
        panic!("expected rows for {sql}")
    };
    rows
}

async fn rejected(db: &Memory, sql: &str, code: &str) {
    let Err(error) = run(db, sql).await else { panic!("accepted {sql}") };
    assert_eq!(error.sqlstate(), code, "{sql}: {error}");
}

#[tokio::test]
async fn invariant_assignment_checks_width_while_casts_truncate_or_pad() {
    let db = Memory::new();
    run(&db, "CREATE TABLE samples(id INTEGER PRIMARY KEY, f BIT(4), v BIT VARYING(4))")
        .await
        .expect("create");
    run(&db, "INSERT INTO samples VALUES(1, X'2', B'01'), (2, B'1'::bit(4), B'')")
        .await
        .expect("insert");
    rejected(&db, "INSERT INTO samples VALUES(3, B'10', B'1')", "22026").await;
    rejected(&db, "UPDATE samples SET v=B'10101'", "22001").await;
    assert_eq!(
        rows(&db, "SELECT f, v FROM samples ORDER BY f").await,
        vec![
            vec![Str("0010".into()), Str("01".into())],
            vec![Str("1000".into()), Str(String::new())]
        ]
    );
    assert_eq!(
        rows(&db, "SELECT '1010'::bit(2), B'1110'::varbit(3), (-1)::bit(5)").await,
        vec![vec![Str("10".into()), Str("111".into()), Str("11111".into())]]
    );
}

#[tokio::test]
async fn invariant_bit_positions_distinguish_offsets_and_string_positions() {
    let db = Memory::new();
    assert_eq!(
        rows(
            &db,
            "SELECT position(B'' IN B''), position(B'' IN B'01'),
        position(B'011' IN B'1011'), get_bit(B'1011',1), set_bit(B'1011',1,1),
        overlay(B'0101' placing '00' from 3), bit_count(X'0F'), length(B'01'||B'0')"
        )
        .await,
        vec![vec![
            Int(0),
            Int(1),
            Int(2),
            Int(0),
            Str("1111".into()),
            Str("0100".into()),
            Int(4),
            Int(3)
        ]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT substring(B'01011' from -1 for 4),
        substring(B'01011' from 3 for 2147483647), get_bit(NULL::bit(4), 2)"
        )
        .await,
        vec![vec![Str("01".into()), Str("011".into()), Null]]
    );
    rejected(&db, "SELECT set_bit(B'101',3,0)", "2202E").await;
    rejected(&db, "SELECT set_bit(B'101',2,2)", "22023").await;
    rejected(&db, "SELECT substring(B'100' from 1 for -1)", "22011").await;
}

#[tokio::test]
async fn invariant_shifts_and_logical_operators_preserve_width() {
    let db = Memory::new();
    assert_eq!(
        rows(
            &db,
            "SELECT ~B'010', B'010' & B'101', B'010' | B'101', B'111' # B'101',
        B'101' << 1, B'101' << -1, B'101' >> 5, B'101' >> -2147483648"
        )
        .await,
        vec![
            ["101", "000", "111", "010", "010", "010", "000", "000"]
                .map(|s| Str(s.into()))
                .to_vec()
        ]
    );
    for op in ["&", "|", "#"] {
        rejected(&db, &format!("SELECT B'01' {op} B'0'"), "22026").await;
    }
    rejected(&db, "SELECT B'001 0'", "22P02").await;
    rejected(&db, "SELECT X'AfG'", "22P02").await;
    rejected(&db, "SELECT bit_count(repeat('1',2147483647)::varbit)", "54000").await;
}

#[tokio::test]
async fn invariant_bit_defaults_preserve_leading_zeroes_after_descriptor_reload() {
    let db = Memory::new();
    run(
        &db,
        "CREATE TABLE masks (id BIGINT PRIMARY KEY, a BIT(4) DEFAULT B'0101',
        b VARBIT(5) DEFAULT '0010', c BIT VARYING DEFAULT X'0A')",
    )
    .await
    .expect("defaults");
    run(&db, "INSERT INTO masks(id) VALUES (1)").await.expect("omitted columns");
    assert_eq!(
        rows(&db, "SELECT a,b,c FROM masks").await,
        vec![vec![Str("0101".into()), Str("0010".into()), Str("00001010".into())]]
    );
}
