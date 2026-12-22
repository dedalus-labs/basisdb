//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Two independent Postgres clients talking to a real BasisDB SQL listener.
#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use basisdb_sql::kv::{Kv, Memory};
use basisdb_sql::serve::{Login, serve};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn connect(config: &Config) -> Result<Client> {
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

async fn setup() -> Result<(Arc<Memory>, Client, Client)> {
    let db = Arc::new(Memory::new());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = Config::new();
    config.host("127.0.0.1").port(listener.local_addr()?.port()).user("tester");
    tokio::spawn(serve(listener, Arc::clone(&db), Login::Trust));
    Ok((db, connect(&config).await?, connect(&config).await?))
}

async fn labels(client: &Client) -> Result<Vec<String>> {
    let rows = client.simple_query("SELECT label FROM items ORDER BY id").await?;
    Ok(rows
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row.get(0).expect("non-null label").to_owned()),
            _ => None,
        })
        .collect())
}

async fn refused(client: &Client, sql: &str, code: &str) {
    let error = client.batch_execute(sql).await.expect_err("statement must fail");
    assert_eq!(
        error.code().map(tokio_postgres::error::SqlState::code),
        Some(code),
        "{sql}: {error:?}"
    );
}

const CREATE: &str = "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT NOT NULL)";

/// Invariant: simplification cannot change an aggregate's lexical owner.
/// Witness: discarded nested references still determine refusals and valid local inputs.
#[tokio::test]
async fn invariant_simplified_aggregate_scope() -> Result<()> {
    let (_, client, _) = setup().await?;
    for sql in [
        "SELECT (SELECT count((SELECT CASE WHEN true THEN 1 ELSE x.k END))) \
         FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count((SELECT coalesce(1, x.k)))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count((SELECT CASE WHEN true THEN 1 ELSE max(x.k+z.k) END \
         FROM (VALUES (1)) z(k)))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT array_agg(1 ORDER BY (SELECT coalesce(1,x.k)))) \
         FROM (VALUES (10),(20)) x(k)",
    ] {
        refused(&client, sql, "0A000").await;
    }
    for (expr, expected) in [
        ("count((SELECT 1 AS a GROUP BY a))", "2"),
        ("count((SELECT CASE WHEN true THEN x.k ELSE y.k END))", "2"),
        ("count((SELECT coalesce(1, y.k)) + x.k)", "2"),
        ("array_agg(x.k ORDER BY (SELECT coalesce(1, y.k)))", "{10,10}"),
    ] {
        let sql =
            format!("SELECT (SELECT {expr} FROM (VALUES (2),(1)) y(k)) FROM (VALUES (10)) x(k)");
        let rows = client.simple_query(&sql).await?;
        let values = rows
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(values, [expected], "{sql}");
    }
    Ok(())
}

/// Invariant: an aggregate never silently changes its owning query.
/// Witness: outer-only arguments return an explicit unsupported error.
#[tokio::test]
async fn invariant_outer_aggregate_scope() -> Result<()> {
    let (_, client, _) = setup().await?;
    for sql in [
        "SELECT (SELECT sum(x.k)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count(x.k)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count(DISTINCT x.k)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT avg(x.k)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT min(x.k)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT max(x.k)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum(x.k + 1)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum(CASE WHEN false THEN x.k ELSE 0 END)) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT (SELECT sum(x.k))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum((SELECT x.k))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum((SELECT (SELECT x.k)))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum((SELECT x.k + y.k FROM (VALUES (1)) y(k)))) \
         FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum((SELECT x.k + (SELECT y.k) FROM (VALUES (1)) y(k)))) \
         FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count(EXISTS (SELECT 1 WHERE x.k > 0))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count(1 IN (SELECT x.k))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT count(x.k IN (SELECT 1))) FROM (VALUES (10),(20)) x(k)",
        "SELECT (SELECT sum((SELECT z.k FROM (VALUES (1)) y(k) \
         CROSS JOIN LATERAL (SELECT x.k + y.k AS k) z))) FROM (VALUES (10),(20)) x(k)",
    ] {
        let result = client.simple_query(sql).await;
        let error = result.expect_err(sql);
        assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("0A000"));
    }
    Ok(())
}

/// Invariant: local aggregate inputs retain their rows and grouping.
/// Witness: correlated filters, local columns and constant arguments still run.
#[tokio::test]
async fn invariant_local_aggregate_scope() -> Result<()> {
    let (_, client, _) = setup().await?;
    for (sql, expected) in [
        ("SELECT sum(k) FROM (VALUES (10),(20)) x(k)", vec!["30"]),
        ("SELECT (SELECT sum(1)) FROM (VALUES (10),(20)) x(k)", vec!["1", "1"]),
        ("SELECT (SELECT count(*)) FROM (VALUES (10),(20)) x(k)", vec!["1", "1"]),
        (
            "SELECT (SELECT sum(y.k + x.k) FROM (VALUES (1),(2)) y(k)) \
             FROM (VALUES (10),(20)) x(k) ORDER BY 1",
            vec!["23", "43"],
        ),
        (
            "SELECT (SELECT sum(y.k) FROM (VALUES (10),(20)) y(k) WHERE y.k=x.k) \
             FROM (VALUES (10),(20)) x(k) ORDER BY 1",
            vec!["10", "20"],
        ),
    ] {
        let rows = client.simple_query(sql).await?;
        let values = rows
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(values, expected, "{sql}");
    }
    Ok(())
}

/// Invariant: subquery-local references do not change aggregate ownership.
/// Witness: closed subqueries and captures of the aggregate input retain their results.
#[tokio::test]
async fn invariant_subquery_aggregate_scope() -> Result<()> {
    let (_, client, _) = setup().await?;
    for (sql, expected) in [
        ("SELECT count(EXISTS (SELECT 1))", vec!["1"]),
        ("SELECT count(1 IN (SELECT 1))", vec!["1"]),
        ("SELECT sum((SELECT 1)) FROM (VALUES (10),(20)) x(k)", vec!["2"]),
        ("SELECT sum((SELECT x.k)) FROM (VALUES (10),(20)) x(k)", vec!["30"]),
        ("SELECT sum((SELECT (SELECT x.k))) FROM (VALUES (10),(20)) x(k)", vec!["30"]),
        ("SELECT count(EXISTS (SELECT 1 WHERE x.k > 0)) FROM (VALUES (10),(20)) x(k)", vec!["2"]),
        ("SELECT count(x.k IN (SELECT x.k)) FROM (VALUES (10),(20)) x(k)", vec!["2"]),
        ("SELECT sum((VALUES (x.k))) FROM (VALUES (10),(20)) x(k)", vec!["30"]),
        ("SELECT sum((SELECT x.k UNION SELECT x.k)) FROM (VALUES (10),(20)) x(k)", vec!["30"]),
        (
            "SELECT sum((SELECT y.k FROM (VALUES (3)) y(k) ORDER BY 1 LIMIT 1)) \
             FROM (VALUES (10),(20)) x(k)",
            vec!["6"],
        ),
        (
            "SELECT sum((SELECT max(y.k + x.k) FROM (VALUES (1),(2)) y(k))) \
             FROM (VALUES (10),(20)) x(k)",
            vec!["34"],
        ),
        (
            "SELECT (SELECT sum((SELECT y.k + x.k)) FROM (VALUES (1),(2)) y(k)) \
             FROM (VALUES (10),(20)) x(k) ORDER BY 1",
            vec!["23", "43"],
        ),
        (
            "SELECT sum((SELECT z.k FROM (VALUES (1)) y(k) \
             CROSS JOIN LATERAL (SELECT y.k + x.k AS k) z)) FROM (VALUES (10),(20)) x(k)",
            vec!["32"],
        ),
    ] {
        let rows = client.simple_query(sql).await?;
        let values = rows
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(values, expected, "{sql}");
    }
    Ok(())
}

/// Invariant: every aggregate input contributes to its owning query.
/// Witness: identical expressions work locally and refuse unsupported outer ownership.
#[tokio::test]
async fn invariant_extended_aggregate_scope() -> Result<()> {
    let (_, client, _) = setup().await?;
    for (expr, expected) in [
        ("array_agg(x.k ORDER BY x.k)", "{10,20}"),
        ("array_agg(1 ORDER BY x.k)", "{1,1}"),
        ("count(1 IN (x.k, 2))", "2"),
        ("sum(DISTINCT x.k)", "30"),
        ("string_agg(x.k::text, ',')", "10,20"),
        ("count(pg_input_is_valid(x.k::text, 'int4'))", "2"),
        ("sum(x.k % 3)", "3"),
        ("sum(bit_count(x.k::bit(8)))", "4"),
        ("sum(date_part('second', to_timestamp(x.k)))", "30"),
        ("sum((SELECT row_number() OVER (ORDER BY x.k)))", "2"),
        ("sum((SELECT lag(x.k, 1, 0) OVER ()))", "0"),
        ("sum((SELECT row_number() OVER (PARTITION BY x.k)))", "2"),
        ("count(EXISTS (SELECT 1 FROM generate_series(1, x.k)))", "2"),
    ] {
        let sql = format!("SELECT {expr} FROM (VALUES (10),(20)) x(k)");
        let rows = client.simple_query(&sql).await?;
        let values = rows
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(values, [expected], "{sql}");
        let sql = format!("SELECT (SELECT {expr}) FROM (VALUES (10),(20)) x(k)");
        let error = client.simple_query(&sql).await.expect_err(&sql);
        assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("0A000"), "{sql}");
    }
    Ok(())
}

/// Invariant: aggregate ownership combines values and ordering without counting nested-local inputs.
/// Witness: mixed argument scopes and closed common-table plans retain PostgreSQL results.
#[tokio::test]
async fn invariant_ordered_aggregate_scope() -> Result<()> {
    let (_, client, _) = setup().await?;
    for (sql, expected) in [
        (
            "SELECT (SELECT array_agg(x.k ORDER BY y.k) FROM (VALUES (2),(1)) y(k)) \
             FROM (VALUES (10),(20)) x(k)",
            vec!["{10,10}", "{20,20}"],
        ),
        (
            "SELECT (SELECT array_agg(y.k ORDER BY x.k, y.k) FROM (VALUES (2),(1)) y(k)) \
             FROM (VALUES (10),(20)) x(k)",
            vec!["{1,2}", "{1,2}"],
        ),
        (
            "SELECT (SELECT count(x.k IN (y.k, 2)) FROM (VALUES (1),(2)) y(k)) \
             FROM (VALUES (10),(20)) x(k)",
            vec!["2", "2"],
        ),
        (
            "SELECT sum((WITH t(k) AS (VALUES (1)) SELECT k FROM t)) FROM (VALUES (10),(20)) x(k)",
            vec!["2"],
        ),
        (
            "SELECT sum((WITH RECURSIVE t(k) AS (VALUES (1) UNION ALL \
             SELECT k + 1 FROM t WHERE k < 2) SELECT sum(k) FROM t)) FROM (VALUES (10),(20)) x(k)",
            vec!["6"],
        ),
    ] {
        let rows = client.simple_query(sql).await?;
        let values = rows
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(values, expected, "{sql}");
    }
    Ok(())
}

/// Invariant: DDL, inserts, updates and deletes in one open transaction
/// appear together exactly once. Witness: the first writer sees its own
/// state, another connection sees no table and COMMIT advances the log once.
#[tokio::test]
async fn commit_the_final_state_in_one_revision() -> Result<()> {
    let (db, first, second) = setup().await?;
    let before = db.snapshot().await?.version();
    first.batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED").await?;
    first.batch_execute(CREATE).await?;
    first.batch_execute("INSERT INTO items VALUES (1,'x'), (2,'y')").await?;
    first.batch_execute("UPDATE items SET label = 'z' WHERE id = 1").await?;
    first.batch_execute("DELETE FROM items WHERE id = 2").await?;
    assert_eq!(labels(&first).await?, ["z"]);
    refused(&second, "SELECT label FROM items", "42P01").await;
    assert_eq!(db.snapshot().await?.version(), before);
    first.batch_execute("COMMIT").await?;
    assert_eq!(db.snapshot().await?.version(), before + 1);
    assert_eq!(labels(&second).await?, ["z"]);
    Ok(())
}

/// Invariant: rollback, abort and disconnect all discard changes. Witness:
/// a unique violation and a separate parse error each poison their block.
#[tokio::test]
async fn discard_uncommitted_writes_on_abort_or_disconnect() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    let start = "BEGIN; INSERT INTO items VALUES (1, 'uncommitted')";
    first.batch_execute(start).await?;
    first.batch_execute("ROLLBACK").await?;
    for (bad, code) in
        [("INSERT INTO items VALUES (1, 'duplicate')", "23505"), ("SELECT (", "42601")]
    {
        first.batch_execute(start).await?;
        refused(&first, bad, code).await;
        refused(&first, "SELECT * FROM items", "25P02").await;
        first.batch_execute("COMMIT").await?;
        assert_eq!(labels(&first).await?, Vec::<String>::new());
    }
    first.batch_execute(start).await?;
    drop(first);
    second.batch_execute("INSERT INTO items VALUES (1, 'committed')").await?;
    assert_eq!(labels(&second).await?, ["committed"]);
    Ok(())
}

/// Invariant: FOR UPDATE validates at commit without blocking the competing writer.
/// Witness: the stale reader cannot publish a write after its dependency changes.
#[tokio::test]
async fn validate_locking_reads_at_commit() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    first.batch_execute("INSERT INTO items VALUES (1, 'original')").await?;
    first.batch_execute("BEGIN; SELECT label FROM items WHERE id = 1 FOR UPDATE").await?;
    assert_eq!(labels(&second).await?, ["original"]);
    let update = second.batch_execute("UPDATE items SET label = 'next' WHERE id = 1");
    timeout(Duration::from_secs(3), update).await??;
    first.batch_execute("INSERT INTO items VALUES (2, 'stale')").await?;
    refused(&first, "COMMIT", "40001").await;
    assert_eq!(labels(&first).await?, ["next"]);
    Ok(())
}

/// Each execution validates both absent and present keys against its own
/// snapshot. A read-only execution must still see the original lock request.
#[tokio::test]
async fn validate_prepared_locking_reads_at_commit() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    let read = first.prepare("SELECT label FROM items WHERE id = $1 FOR UPDATE").await?;
    assert_eq!(read.params(), &[tokio_postgres::types::Type::INT8]);
    assert_eq!(read.columns()[0].name(), "label");
    first.batch_execute("BEGIN").await?;
    assert_eq!(first.query(&read, &[&1_i64]).await?.len(), 0);
    second.batch_execute("INSERT INTO items VALUES (1, 'other')").await?;
    first.batch_execute("INSERT INTO items VALUES (2, 'stale')").await?;
    refused(&first, "COMMIT", "40001").await;
    first.batch_execute("BEGIN").await?;
    let row = first.query_one(&read, &[&1_i64]).await?;
    assert_eq!(row.try_get::<_, &str>(0)?, "other");
    second.batch_execute("DELETE FROM items WHERE id=1").await?;
    first.batch_execute("INSERT INTO items VALUES (2, 'stale')").await?;
    refused(&first, "COMMIT", "40001").await;
    first.batch_execute("BEGIN READ ONLY").await?;
    let error = first.query(&read, &[&1_i64]).await.expect_err("read-only locking read");
    assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("25006"));
    first.batch_execute("ROLLBACK").await?;
    assert_eq!(labels(&second).await?, Vec::<String>::new());
    Ok(())
}

/// Invariant: a deletion after a scan invalidates a decision made using
/// that scan. Witness: an independent client commits a delete.
#[tokio::test]
async fn reject_deleted_dependencies_at_commit() -> Result<()> {
    let (db, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    first.batch_execute("INSERT INTO items VALUES (1, 'pending')").await?;
    first.batch_execute("BEGIN; SELECT id FROM items WHERE label='pending' FOR UPDATE").await?;
    for delete in basisdb_sql::parse("DELETE FROM items WHERE id=1")? {
        basisdb_sql::session::execute(&*db, &delete).await?;
    }
    first.batch_execute("INSERT INTO items VALUES (2, 'admitted')").await?;
    refused(&first, "COMMIT", "40001").await;
    assert_eq!(labels(&first).await?, Vec::<String>::new());
    assert_eq!(labels(&second).await?, Vec::<String>::new());
    Ok(())
}

/// Invariant: dropping and re-creating a table in one transaction replaces
/// every old row, even when the new table reuses an old primary key.
#[tokio::test]
async fn replace_a_table_in_one_transaction() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    first.batch_execute("INSERT INTO items VALUES (1,'first'), (2,'second')").await?;
    first.batch_execute("BEGIN; DROP TABLE items").await?;
    first.batch_execute(CREATE).await?;
    first.batch_execute("INSERT INTO items VALUES (1,'replacement')").await?;
    assert_eq!(labels(&first).await?, ["replacement"]);
    assert_eq!(labels(&second).await?, ["first", "second"]);
    first.batch_execute("COMMIT").await?;
    assert_eq!(labels(&second).await?, ["replacement"]);
    Ok(())
}

/// Invariant: transaction reads share a snapshot. Witness: a concurrent
/// committed update cannot change the result of a repeated point read.
#[tokio::test]
async fn share_one_snapshot_across_reads() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    // Publish the fixture before starting the transaction that pins its snapshot.
    first.batch_execute("INSERT INTO items VALUES (1,'original')").await?;
    first.batch_execute("BEGIN").await?;
    assert_eq!(labels(&first).await?, ["original"]);
    second.batch_execute("UPDATE items SET label='new' WHERE id=1").await?;
    assert_eq!(labels(&first).await?, ["original"]);
    first.batch_execute("COMMIT").await?;
    assert_eq!(labels(&first).await?, ["new"]);
    Ok(())
}

async fn identity(client: &Client, label: &str) -> Result<String> {
    let sql = format!("INSERT INTO ids (v) VALUES ('{label}') RETURNING id");
    let rows = client.simple_query(&sql).await?;
    let SimpleQueryMessage::Row(row) = &rows[1] else {
        return Err("expected RETURNING row".into());
    };
    Ok(row.get(0).expect("identity").to_owned())
}

/// Invariant: nextval is not undone by a lost or aborted transaction.
/// Witness: two connections allocate ranges, one rolls back, the other
/// continues from the global high water mark even on its old snapshot.
#[tokio::test]
async fn retain_identity_reservations_on_abort() -> Result<()> {
    let (_, a, b) = setup().await?;
    a.batch_execute("CREATE TABLE ids (id INTEGER PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, v TEXT NOT NULL)").await?;
    a.batch_execute("BEGIN").await?;
    b.batch_execute("BEGIN").await?;
    assert_eq!(identity(&a, "first").await?, "1");
    assert_eq!(identity(&b, "second").await?, "2");
    b.batch_execute("COMMIT").await?;
    a.batch_execute("ROLLBACK").await?;
    a.batch_execute("INSERT INTO ids(v) VALUES ('a'),('b')").await?;
    refused(&a, "INSERT INTO ids (v) VALUES (NULL)", "23502").await;
    assert_eq!(identity(&b, "last").await?, "6");
    a.batch_execute("DROP TABLE ids; CREATE TABLE ids(id BIGINT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, v TEXT)").await?;
    assert_eq!(identity(&a, "new").await?, "1");
    Ok(())
}

/// Invariant: an identity born in an uncommitted CREATE TABLE belongs
/// only to that catalog incarnation, including on rollback.
#[tokio::test]
async fn roll_back_identity_ddl() -> Result<()> {
    let (_, a, b) = setup().await?;
    let ddl =
        "BEGIN; CREATE TABLE ids(id BIGINT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, v TEXT)";
    a.batch_execute(ddl).await?;
    assert_eq!(identity(&a, "temporary").await?, "1");
    a.batch_execute("ROLLBACK").await?;
    b.batch_execute(ddl).await?;
    assert_eq!(identity(&b, "committed").await?, "1");
    b.batch_execute("COMMIT").await?;
    assert_eq!(identity(&a, "next").await?, "2");
    Ok(())
}

/// Invariant: an empty secondary-index range also guards against a
/// matching insert. A change outside the scanned prefix needn't conflict.
#[tokio::test]
async fn validate_only_the_secondary_prefix_read() -> Result<()> {
    let (_, a, b) = setup().await?;
    a.batch_execute("CREATE TABLE entries (org TEXT, id INT, label TEXT, PRIMARY KEY(org,id)); CREATE INDEX labels ON entries(org,label); CREATE TABLE results(id INT PRIMARY KEY)").await?;
    let begin = "BEGIN; SELECT id FROM entries WHERE org='alpha' AND label='lee' FOR UPDATE";
    a.batch_execute(begin).await?;
    b.batch_execute("INSERT INTO entries VALUES ('alpha',1,'leeds')").await?;
    a.batch_execute("INSERT INTO results VALUES (1); COMMIT").await?;
    a.batch_execute(begin).await?;
    b.batch_execute("INSERT INTO entries VALUES ('alpha',2,'lee')").await?;
    a.batch_execute("INSERT INTO results VALUES (2)").await?;
    refused(&a, "COMMIT", "40001").await;
    a.batch_execute(begin).await?;
    b.batch_execute("DELETE FROM entries WHERE label='lee' AND org='alpha'").await?;
    a.batch_execute("INSERT INTO results VALUES (2)").await?;
    refused(&a, "COMMIT", "40001").await;
    b.batch_execute("INSERT INTO results VALUES (2)").await?;
    Ok(())
}

/// Invariant: secondary lookups read the same transaction overlay as
/// primary lookups, including moves into and out of partial indexes.
#[tokio::test]
async fn include_pending_updates_in_secondary_reads() -> Result<()> {
    let (_, a, b) = setup().await?;
    a.batch_execute("CREATE TABLE entries(id INT PRIMARY KEY, label TEXT, kind TEXT); CREATE INDEX live_label ON entries(label) WHERE kind='live'; INSERT INTO entries VALUES (1,'lee','live')").await?;
    a.batch_execute("BEGIN; UPDATE entries SET label='jo' WHERE id=1").await?;
    let lookup = "SELECT id FROM entries WHERE label='jo' AND kind='live'";
    let hits = |messages: Vec<SimpleQueryMessage>| {
        messages.iter().filter(|m| matches!(m, SimpleQueryMessage::Row(_))).count()
    };
    assert_eq!(hits(a.simple_query(lookup).await?), 1);
    assert_eq!(hits(b.simple_query(lookup).await?), 0);
    a.batch_execute("UPDATE entries SET kind='expired' WHERE label='jo' AND kind='live'").await?;
    assert_eq!(hits(a.simple_query(lookup).await?), 0);
    a.batch_execute("ROLLBACK").await?;
    assert_eq!(
        hits(a.simple_query("SELECT id FROM entries WHERE label='lee' AND kind='live'").await?),
        1
    );
    Ok(())
}

/// A default written in one statement must equal `NOW()` in a later statement.
#[tokio::test]
async fn share_transaction_time_with_column_defaults() -> Result<()> {
    let (_, client, _) = setup().await?;
    client
        .batch_execute(
            "CREATE TABLE events (id BIGINT PRIMARY KEY, at_time TIMESTAMPTZ DEFAULT NOW())",
        )
        .await?;
    client.batch_execute("BEGIN").await?;
    client.batch_execute("INSERT INTO events (id) VALUES (1)").await?;
    let rows = client.simple_query("SELECT at_time = NOW() FROM events").await?;
    let SimpleQueryMessage::Row(row) = &rows[1] else {
        return Err("expected one timestamp comparison".into());
    };
    assert_eq!(row.get(0), Some("t"));
    client.batch_execute("COMMIT").await?;
    Ok(())
}

/// Deleting a row from a query input invalidates a dependent write, even
/// when the eventual write belongs to a different table.
#[tokio::test]
async fn validate_every_read_before_committing_a_dependent_write() -> Result<()> {
    let (_, a, b) = setup().await?;
    a.batch_execute(CREATE).await?;
    a.batch_execute("CREATE TABLE stock (id BIGINT PRIMARY KEY)").await?;
    a.batch_execute("INSERT INTO items VALUES (1,'listed')").await?;
    for sql in [
        "SELECT i.label FROM items i JOIN stock g ON i.id=g.id",
        "SELECT i.label FROM items i WHERE EXISTS (SELECT 1 FROM stock g WHERE g.id=i.id)",
        "SELECT label FROM items INTERSECT SELECT 'listed' FROM stock",
    ] {
        a.batch_execute("INSERT INTO stock VALUES (1)").await?;
        a.batch_execute("BEGIN").await?;
        let result = a.simple_query(sql).await?;
        assert!(result.iter().any(|m| matches!(m, SimpleQueryMessage::Row(_))));
        b.batch_execute("DELETE FROM stock WHERE id=1").await?;
        a.batch_execute("INSERT INTO items VALUES (2,'stale')").await?;
        refused(&a, "COMMIT", "40001").await;
        assert_eq!(labels(&b).await?, vec!["listed"]);
    }
    Ok(())
}

/// A cardinality violation must abort the enclosing transaction on the wire.
#[tokio::test]
async fn abort_on_multiple_scalar_rows() -> Result<()> {
    let (_, a, _) = setup().await?;
    a.batch_execute("BEGIN").await?;
    refused(&a, "SELECT (VALUES (1), (2))", "21000").await;
    refused(&a, "SELECT 1", "25P02").await;
    a.batch_execute("ROLLBACK").await?;
    Ok(())
}

/// A view of a temporary relation shadows a permanent view only on its
/// creating socket. DROP uses the same namespace as a query.
#[tokio::test]
async fn a_temporary_view_cannot_drop_a_permanent_view() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute("CREATE VIEW items AS SELECT 1 AS id, 'shared' AS label").await?;
    first.batch_execute("CREATE TEMP TABLE private_data(id INT, label TEXT)").await?;
    first.batch_execute("INSERT INTO private_data VALUES (2, 'local')").await?;
    first.batch_execute("CREATE VIEW items AS SELECT * FROM private_data").await?;
    assert_eq!(labels(&first).await?, ["local"]);
    assert_eq!(labels(&second).await?, ["shared"]);
    first.batch_execute("DROP VIEW items").await?;
    assert_eq!(labels(&first).await?, ["shared"]);
    assert_eq!(labels(&second).await?, ["shared"]);
    Ok(())
}

/// A concurrent table drop and view creation cannot both commit. The view
/// observes the base descriptor and the drop observes the view namespace.
#[tokio::test]
async fn a_view_cannot_outlive_its_base_table_after_concurrent_ddl() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    let view = "CREATE VIEW names AS SELECT label FROM items";
    first.batch_execute("BEGIN; DROP TABLE items").await?;
    second.batch_execute(view).await?;
    refused(&first, "COMMIT", "40001").await;
    first.batch_execute("SELECT * FROM names; DROP VIEW names").await?;

    first.batch_execute("BEGIN").await?;
    first.batch_execute(view).await?;
    second.batch_execute("DROP TABLE items").await?;
    refused(&first, "COMMIT", "40001").await;
    refused(&second, "SELECT * FROM names", "42P01").await;
    Ok(())
}

/// DROP INDEX must resolve both temporary and persistent indexes by name.
#[tokio::test]
async fn a_temporary_index_cannot_remove_a_permanent_constraint() -> Result<()> {
    let (_, first, second) = setup().await?;
    first.batch_execute(CREATE).await?;
    first.batch_execute("CREATE UNIQUE INDEX by_label ON items(label)").await?;
    first.batch_execute("INSERT INTO items VALUES (1,'shared')").await?;
    first.batch_execute("CREATE TEMP TABLE scratch(id INT)").await?;
    first.batch_execute("CREATE INDEX by_label ON scratch(id)").await?;
    first.batch_execute("DROP INDEX by_label").await?;
    refused(&second, "INSERT INTO items VALUES (2,'shared')", "23505").await;
    assert_eq!(labels(&first).await?, ["shared"]);
    Ok(())
}

/// A single simple-query message is atomic up to each explicit boundary.
#[tokio::test]
async fn reject_the_whole_message_after_a_duplicate() -> Result<()> {
    let (_, a, b) = setup().await?;
    a.batch_execute(CREATE).await?;
    let duplicate = "INSERT INTO items VALUES(1,'first');INSERT INTO items VALUES(1,'second')";
    refused(&a, duplicate, "23505").await;
    assert_eq!(labels(&b).await?, Vec::<String>::new());
    a.batch_execute("INSERT INTO items VALUES(1,'first'); BEGIN; ROLLBACK").await?;
    assert_eq!(labels(&b).await?, Vec::<String>::new());
    a.batch_execute(
        "INSERT INTO items VALUES(1,'first'); COMMIT; INSERT INTO items VALUES(2,'second')",
    )
    .await?;
    assert_eq!(labels(&b).await?, ["first", "second"]);
    Ok(())
}

/// A dump can keep reading its original descriptor and rows while another
/// connection modifies and even replaces the live table.
#[tokio::test]
async fn a_read_only_dump_pins_the_relation_and_its_contents() -> Result<()> {
    use futures::{TryStreamExt, pin_mut};

    let (_, reader, writer) = setup().await?;
    writer.batch_execute(CREATE).await?;
    writer.batch_execute("INSERT INTO items VALUES (1,'original')").await?;
    reader
        .batch_execute("BEGIN; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    reader.batch_execute("LOCK TABLE public.items IN ACCESS SHARE MODE").await?;
    let row = reader.query_one("SELECT current_setting('transaction_read_only'), current_setting('transaction_isolation')", &[]).await?;
    assert_eq!(row.try_get::<_, &str>(0)?, "on");
    assert_eq!(row.try_get::<_, &str>(1)?, "repeatable read");
    writer.batch_execute("DROP TABLE items; CREATE TABLE items (replacement BIGINT)").await?;
    assert_eq!(labels(&reader).await?, ["original"]);
    let stream = reader.copy_out("COPY public.items (id, label) TO STDOUT").await?;
    pin_mut!(stream);
    let mut bytes = Vec::new();
    while let Some(row) = stream.try_next().await? {
        bytes.extend_from_slice(&row);
    }
    assert_eq!(bytes, b"1\toriginal\n");
    reader.batch_execute("COMMIT; SELECT replacement FROM items").await?;
    refused(&reader, "LOCK TABLE public.items IN ACCESS SHARE MODE", "25P01").await;
    reader.batch_execute("BEGIN").await?;
    refused(&reader, "LOCK TABLE public.unknown IN ACCESS SHARE MODE", "42P01").await;
    reader.batch_execute("ROLLBACK").await?;
    Ok(())
}

#[tokio::test]
async fn read_only_rejects_writes_before_reserving_identity_values() -> Result<()> {
    let (_, db, _) = setup().await?;
    db.batch_execute("CREATE TABLE ids(id BIGSERIAL PRIMARY KEY, label TEXT)").await?;
    let insert = db.prepare("INSERT INTO ids (label) VALUES ($1)").await?;
    for command in [
        "INSERT INTO ids (label) VALUES ('x')",
        "UPDATE ids SET label='x'",
        "DELETE FROM ids",
        "SELECT * FROM ids FOR UPDATE",
        "CREATE TABLE unwanted (n INT)",
        "TRUNCATE ids",
        "DROP TABLE ids",
    ] {
        db.batch_execute("BEGIN READ ONLY").await?;
        refused(&db, command, "25006").await;
        refused(&db, "SELECT 1", "25P02").await;
        db.batch_execute("ROLLBACK").await?;
    }
    db.batch_execute("BEGIN; SET TRANSACTION READ ONLY").await?;
    let error = db.execute(&insert, &[&"prepared"]).await.expect_err("read-only prepared write");
    assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("25006"));
    db.batch_execute("ROLLBACK; BEGIN READ ONLY").await?;
    let Err(error) = db.copy_in::<_, &[u8]>("COPY ids(label) FROM STDIN").await else {
        return Err("COPY must fail before accepting data".into());
    };
    assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("25006"));
    db.batch_execute("ROLLBACK").await?;
    db.execute(&insert, &[&"first"]).await?;
    assert_eq!(db.query_one("SELECT id FROM ids", &[]).await?.try_get::<_, i64>(0)?, 1);
    Ok(())
}

#[tokio::test]
async fn read_only_cannot_be_disabled_after_the_first_query() -> Result<()> {
    let (_, db, _) = setup().await?;
    db.batch_execute("BEGIN READ ONLY; SELECT 1").await?;
    refused(&db, "SET TRANSACTION READ WRITE", "25001").await;
    db.batch_execute("ROLLBACK; BEGIN READ ONLY; RESET ALL").await?;
    refused(&db, CREATE, "25006").await;
    db.batch_execute("ROLLBACK").await?;
    Ok(())
}
