//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! PostgreSQL distinguishes repeated assignments from duplicate column names,
//! and a missing index from a missing table.

use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let statements = basisdb_sql::parse(sql).map_err(basisdb_sql::Error::from)?;
    execute(db, &statements[0]).await
}

async fn failure(db: &Memory, sql: &str, code: &str, message: Option<&str>) {
    let result = run(db, sql).await;
    let error = result.as_ref().err();
    assert_eq!(error.map(ServeError::sqlstate), Some(code), "{sql}: {result:?}");
    if let Some(expected) = message {
        assert_eq!(error.map(ToString::to_string).as_deref(), Some(expected), "{sql}");
    }
}

#[tokio::test]
async fn duplicate_assignments_fail_before_mutating_rows() -> Result<(), ServeError> {
    let db = Memory::new();
    run(&db, "CREATE TABLE events (id integer PRIMARY KEY, n integer)").await?;
    run(&db, "INSERT INTO events VALUES (1,11), (2,22)").await?;
    let select = "SELECT id, n FROM events ORDER BY id";
    let original = run(&db, select).await?;
    for (sql, name) in [
        ("UPDATE events SET n=1, n=2", "n"),
        ("UPDATE events SET n=1, N=2 WHERE false", "n"),
        ("UPDATE events SET id=1, id=2", "id"),
    ] {
        let message = format!(r#"multiple assignments to same column "{name}""#);
        failure(&db, sql, "42601", Some(&message)).await;
    }
    failure(&db, "UPDATE events SET id=1", "0A000", None).await;
    failure(&db, "INSERT INTO events(n,n) VALUES (2,3)", "42701", None).await;
    failure(&db, "CREATE TABLE duplicate_columns(n int, n int)", "42701", None).await;
    assert_eq!(run(&db, select).await?, original);
    Ok(())
}

#[tokio::test]
async fn missing_indexes_report_the_resolved_index_name() -> Result<(), ServeError> {
    let db = Memory::new();
    run(&db, "CREATE TABLE events (n integer)").await?;
    run(&db, "CREATE INDEX by_value ON events(n)").await?;
    run(&db, "DROP INDEX by_value").await?;
    for (sql, name) in [
        ("DROP INDEX by_value", "by_value"),
        ("DROP INDEX public.missing", "missing"),
        (r#"DROP INDEX "Missing""#, "Missing"),
    ] {
        let message = format!(r#"index "{name}" does not exist"#);
        failure(&db, sql, "42704", Some(&message)).await;
    }
    run(&db, "DROP INDEX IF EXISTS missing").await?;
    failure(&db, "DROP TABLE absent", "42P01", None).await;
    Ok(())
}
