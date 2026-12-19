//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scalar routines run in their calling transaction and have no table access.

use basisdb_sql::kv::Memory;
use basisdb_sql::serve::{Login, serve};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

async fn connect() -> TestResult<Client> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("postgres://tester@{}/test", listener.local_addr()?);
    tokio::spawn(serve(listener, Arc::new(Memory::new()), Login::Trust));
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

const CREATE: &str = "CREATE FUNCTION calculate(input text) RETURNS text AS $body$
    DECLARE answer text;
    BEGIN
        EXECUTE 'SELECT ' || input INTO answer;
        RETURN answer;
    EXCEPTION WHEN OTHERS THEN
        RETURN 'failed: ' || SQLERRM;
    END;
$body$ LANGUAGE plpgsql";

#[tokio::test]
async fn invariant_routines_share_transaction_visibility() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("BEGIN").await?;
    client.batch_execute(CREATE).await?;
    let stmt = client.prepare("SELECT calculate($1)").await?;
    for (input, expected) in [
        ("6 * 7", "42"),
        ("interval '1 day' + interval '1 day'", "2 days"),
        ("interval 'infinity' - interval 'infinity'", "failed: interval out of range"),
        ("'Hello' || ' ' || 'world'", "Hello world"),
    ] {
        assert_eq!(client.query_one(&stmt, &[&input]).await?.try_get::<_, String>(0)?, expected);
    }
    client.batch_execute("ROLLBACK").await?;
    assert!(client.query(&stmt, &[&"6 * 7"]).await.is_err());
    client.batch_execute(CREATE).await?;
    let Err(conflict) = client.batch_execute(CREATE).await else {
        return Err("created duplicate routine".into());
    };
    assert_eq!(conflict.code(), Some(&tokio_postgres::error::SqlState::DUPLICATE_FUNCTION));
    client
        .batch_execute(
            "CREATE FUNCTION add_days(x text) RETURNS text AS $$
       DECLARE v text;
       BEGIN
         EXECUTE 'SELECT 3+4' INTO v;
         EXECUTE format('SELECT %s + %s', v, x) INTO v;
         RETURN v;
       END $$ LANGUAGE plpgsql",
        )
        .await?;
    let row = client.query_one("SELECT add_days('2')", &[]).await?;
    assert_eq!(row.try_get::<_, String>(0)?, "9");
    client.batch_execute("DROP FUNCTION calculate(text)").await?;
    assert!(client.prepare("SELECT calculate('2')").await.is_err());
    Ok(())
}

#[tokio::test]
async fn invariant_routine_code_is_closed_over_its_frame() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE items (id INTEGER PRIMARY KEY)").await?;
    for body in [
        "RETURN (SELECT 1);",
        "RETURN faulty('arg');",
        "DELETE FROM items; RETURN 'ok';",
        "EXECUTE 'SELECT 1 FROM items' INTO x; RETURN x;",
        "EXECUTE 'DELETE FROM items' INTO x; RETURN x;",
    ] {
        let sql = format!(
            "CREATE FUNCTION faulty(x text) RETURNS text AS $$ BEGIN {body} END $$ LANGUAGE plpgsql"
        );
        assert!(client.batch_execute(&sql).await.is_err(), "{body}");
    }
    client.batch_execute(CREATE).await?;
    for input in [
        "1 FROM items",
        "1; DROP TABLE items",
        "(SELECT 1)",
        "calculate('1')",
        "pg_sleep(1)",
        "$1",
        "format('%s', 1)",
    ] {
        assert!(client.query_one("SELECT calculate($1)", &[&input]).await.is_err(), "{input}");
    }
    let row = client.query_one("SELECT count(*) FROM items", &[]).await?;
    assert_eq!(row.try_get::<_, i64>(0)?, 0);
    Ok(())
}

#[tokio::test]
async fn invariant_format_quotes_literals_and_preserves_nulls() -> TestResult<()> {
    let client = connect().await?;
    let row = client.query_one("SELECT format('%s%% %L %L','tax','O''Brien',NULL)", &[]).await?;
    assert_eq!(row.try_get::<_, String>(0)?, "tax% 'O''Brien' NULL");
    client
        .batch_execute(
            "CREATE FUNCTION join_text(x text,y text) RETURNS text AS
        $$ BEGIN RETURN x || '-' || y; END $$ LANGUAGE plpgsql",
        )
        .await?;
    let row = client.query_one("SELECT join_text('one','two'),join_text('one',NULL)", &[]).await?;
    assert_eq!(row.try_get::<_, String>(0)?, "one-two");
    assert_eq!(row.try_get::<_, Option<String>>(1)?, None);
    Ok(())
}
