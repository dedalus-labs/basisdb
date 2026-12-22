//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Integer input and column width witnesses from the PostgreSQL dialect.
#![allow(clippy::expect_used, clippy::panic)]
use basisdb_mvcc::Value;
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let statements = basisdb_sql::parse(sql).expect(sql);
    assert_eq!(statements.len(), 1);
    execute(db, &statements[0]).await
}

async fn check_error(db: &Memory, sql: &str, state: &str) {
    assert_eq!(run(db, sql).await.expect_err(sql).sqlstate(), state, "{sql}");
}

/// Invariant: every persisted integer fits the column even in a multirow write.
/// Witness: each width accepts its inclusive endpoints. One more or less
/// rejects the entire statement and leaves those two rows untouched.
#[tokio::test]
async fn enforce_integer_width_on_write() {
    for (ty, bits) in [
        ("integer", 32),
        ("int", 32),
        ("int4", 32),
        ("smallint", 16),
        ("int2", 16),
        ("bigint", 64),
        ("int8", 64),
    ] {
        let db = Memory::new();
        let half = 1_i128 << (bits - 1);
        let (min, max) = (-half, half - 1);
        run(&db, &format!("CREATE TABLE t (id INT PRIMARY KEY, x {ty})")).await.expect(ty);
        for bad in [min - 1, max + 1] {
            for literal in [bad.to_string(), format!("'{bad}'")] {
                check_error(&db, &format!("INSERT INTO t VALUES (0, 0), (1,{literal})"), "22003")
                    .await;
            }
        }
        run(&db, &format!("INSERT INTO t VALUES (1,{min}),(2,'{max}')")).await.expect(ty);
        check_error(&db, "UPDATE t SET x=x+1", "22003").await;
        check_error(&db, "UPDATE t SET x=x-1", "22003").await;
        let Output::Rows { rows, .. } =
            run(&db, "SELECT x FROM t ORDER BY id").await.expect("read back")
        else {
            panic!("query produced no rows")
        };
        assert_eq!(
            rows,
            vec![
                vec![Value::Int(i64::try_from(min).expect("min"))],
                vec![Value::Int(i64::try_from(max).expect("max"))]
            ]
        );
    }
}

/// Invariant: integer conversion and parser errors are distinguishable.
/// Witness: valid INSERT statements with malformed integer values.
#[tokio::test]
async fn report_invalid_integer_text() {
    let db = Memory::new();
    run(&db, "CREATE TABLE t (x BIGINT PRIMARY KEY)").await.expect("create table");
    for s in ["bad", "", "1.5", "+", "9223372036854775808x", "1__0", "_3", "3_", "0x-1", "-+1"] {
        check_error(&db, &format!("INSERT INTO t VALUES ('{s}')"), "22P02").await;
    }
    run(&db, "INSERT INTO t VALUES ('  +13   ')").await.expect("leading plus and spaces");
    check_error(&db, "INSERT INTO t VALUES (13)", "23505").await;
    run(&db, "INSERT INTO t VALUES ('0x_42'),('1_2'),('-0o10'),('0b100')")
        .await
        .expect("Postgres bases and separators");
    for duplicate in [66, 12, -8, 4] {
        check_error(&db, &format!("INSERT INTO t VALUES ({duplicate})"), "23505").await;
    }
}

/// Invariant: integer expressions resolve their width before the assignment.
/// Witness: widening the target does not hide a narrower intermediate overflow.
#[tokio::test]
async fn check_overflow_at_the_declared_width() {
    use basisdb_sql::logical::LType::{Int, Int2, Int4};
    let db = Memory::new();
    run(&db, "CREATE TABLE t(s SMALLINT PRIMARY KEY, i INTEGER, b BIGINT)")
        .await
        .expect("create table");
    run(&db, "INSERT INTO t VALUES (-32768,2147483647,1)").await.expect("insert");
    let Output::Rows { columns, .. } =
        run(&db, "SELECT s,i,b,s+1,i+b FROM t WHERE s=-32768").await.expect("types")
    else {
        panic!("expected typed rows");
    };
    assert_eq!(
        columns.into_iter().map(|(_, ty)| ty).collect::<Vec<_>>(),
        [Int2, Int4, Int, Int4, Int]
    );
    for q in
        ["UPDATE t SET b=i+1", "UPDATE t SET b=-s", "SELECT abs(s) FROM t", "SELECT s+s FROM t"]
    {
        check_error(&db, q, "22003").await;
    }
    check_error(&db, "SELECT CAST('9223372036854775808' AS BIGINT)", "22003").await;
    check_error(&db, "SELECT CAST('bad' AS BIGINT)", "22P02").await;
}

/// Every signed integer operation must preserve the operand width. A
/// remainder can exist even when the corresponding quotient overflows.
#[tokio::test]
async fn integer_operators_preserve_width_and_sign() {
    let db = Memory::new();
    for (sql, expected) in [
        (
            "SELECT (-32768)::int2 % (-1)::int2, (-1::int2<<15), (-1::int4<<31)",
            vec![0, i64::from(i16::MIN), i64::from(i32::MIN)],
        ),
        ("SELECT -42::int8 # 15::int8, -1::int8 >> 4, ~0::int2", vec![-39, -1, -1]),
        ("SELECT 3::int4 << 32, 1::int2 << 16, 1::int2 << 32", vec![3, 0, 1]),
        ("SELECT gcd(-330,462), lcm(-330,462), lcm((-2147483648)::int4,0)", vec![66, 2310, 0]),
    ] {
        let Output::Rows { rows, .. } = run(&db, sql).await.expect(sql) else {
            panic!("missing result")
        };
        assert_eq!(rows, vec![expected.into_iter().map(Value::Int).collect::<Vec<_>>()], "{sql}");
    }
    check_error(&db, "SELECT 1%0", "22012").await;
    check_error(&db, "SELECT gcd((-2147483648)::int4,0)", "22003").await;
    check_error(&db, "SELECT lcm(2147483647,2)", "22003").await;
}

#[tokio::test]
async fn reject_unary_plus_on_text_columns() {
    let db = Memory::new();
    run(&db, "CREATE TABLE names (label TEXT)").await.expect("create");
    check_error(&db, "SELECT +label FROM names", "42883").await;
}
