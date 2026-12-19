//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Exercise real Parse, Bind, Describe and Execute messages from tokio-postgres.

use std::sync::Arc;

use basisdb_sql::kv::Memory;
use basisdb_sql::serve::{Login, serve};
use tokio::net::TcpListener;
use tokio_postgres::types::Type;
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

/// Reusing a prepared query must observe new commits on each execution.
#[tokio::test]
async fn invariant_portals_rebind_without_capturing_rows() -> TestResult<()> {
    let client = connect().await?;
    client
        .batch_execute("CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, live BOOL)")
        .await?;
    let read = client.prepare("SELECT id, label, live FROM items WHERE id = $1 OR id = $1").await?;
    assert_eq!(read.params(), &[Type::INT8]);
    assert_eq!(read.columns()[0].type_(), &Type::INT8);
    assert_eq!(read.columns()[1].name(), "label");
    assert_eq!(client.query(&read, &[&1_i64]).await?.len(), 0);
    let write = client.prepare("INSERT INTO items VALUES ($1,$2,$3) RETURNING id").await?;
    assert_eq!(write.params(), &[Type::INT8, Type::TEXT, Type::BOOL]);
    let label = "a'b; SELECT 1 -- $1";
    for id in [1_i64, i64::MAX] {
        let output = client.query_one(&write, &[&id, &label, &None::<bool>]).await?;
        assert_eq!(output.try_get::<_, i64>(0)?, id);
        let row = client.query_one(&read, &[&id]).await?;
        assert_eq!(row.try_get::<_, i64>(0)?, id);
        assert_eq!(row.try_get::<_, &str>(1)?, label);
        assert_eq!(row.try_get::<_, Option<bool>>(2)?, None);
    }
    Ok(())
}

/// An integer parameter's declared width must survive small values and NULL.
#[tokio::test]
async fn invariant_parameter_types_are_stable_across_values() -> TestResult<()> {
    let client = connect().await?;
    let types = [Type::INT2, Type::INT4, Type::INT8, Type::BOOL, Type::BYTEA];
    let stmt = client.prepare_typed("SELECT $1,$2,$3,$4,$5", &types).await?;
    assert_eq!(stmt.params(), &types);
    let bytes = [0_u8, 255, 42];
    let row = client.query_one(&stmt, &[&-1_i16, &42_i32, &3_i64, &true, &&bytes[..]]).await?;
    assert_eq!(row.try_get::<_, i16>(0)?, -1);
    assert_eq!(row.try_get::<_, i32>(1)?, 42);
    assert_eq!(row.try_get::<_, i64>(2)?, 3);
    assert!(row.try_get::<_, bool>(3)?);
    assert_eq!(row.try_get::<_, Vec<u8>>(4)?, bytes);
    let row = client
        .query_one(
            &stmt,
            &[&None::<i16>, &None::<i32>, &None::<i64>, &None::<bool>, &None::<Vec<u8>>],
        )
        .await?;
    assert_eq!(row.try_get::<_, Option<i64>>(2)?, None);
    Ok(())
}

/// Preparing must never execute writes. Simple and extended queries share
/// the connection's pending writes and rollback boundary.
#[tokio::test]
async fn invariant_prepared_writes_obey_the_open_transaction() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE counts (id INTEGER PRIMARY KEY)").await?;
    let write = client.prepare("INSERT INTO counts VALUES ($1)").await?;
    let read = client.prepare("SELECT id FROM counts").await?;
    assert_eq!(write.params(), &[Type::INT4]);
    assert_eq!(client.query(&read, &[]).await?.len(), 0);
    client.batch_execute("BEGIN").await?;
    assert_eq!(client.execute(&write, &[&7_i32]).await?, 1);
    assert_eq!(client.query_one(&read, &[]).await?.try_get::<_, i32>(0)?, 7);
    let Err(duplicate) = client.execute(&write, &[&7_i32]).await else {
        return Err("duplicate write succeeded".into());
    };
    assert_eq!(duplicate.code(), Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION));
    let Err(aborted) = client.query(&read, &[]).await else {
        return Err("query succeeded in failed transaction".into());
    };
    assert_eq!(aborted.code(), Some(&tokio_postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION));
    client.batch_execute("ROLLBACK").await?;
    assert_eq!(client.query(&read, &[]).await?.len(), 0);
    Ok(())
}

/// An optimistic read cannot emulate blocking policies or nested row locks.
#[tokio::test]
async fn invariant_refuse_unsupported_row_locks_on_both_protocols() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE items (id INTEGER PRIMARY KEY)").await?;
    for sql in [
        "SELECT id FROM items FOR SHARE",
        "SELECT id FROM items FOR UPDATE OF items",
        "SELECT id FROM items FOR UPDATE NOWAIT",
        "SELECT id FROM items FOR UPDATE SKIP LOCKED",
        "SELECT id FROM (SELECT id FROM items FOR UPDATE) AS locked",
    ] {
        let Err(parse) = client.prepare(sql).await else {
            return Err(format!("prepared unsupported query {sql}").into());
        };
        let Err(simple) = client.batch_execute(sql).await else {
            return Err(format!("executed unsupported query {sql}").into());
        };
        for error in [parse, simple] {
            assert_eq!(
                error.code(),
                Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
                "{sql}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A changed result contract must be refused before an autocommit writes.
#[tokio::test]
async fn invariant_stale_returning_type_cannot_commit() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE entries (id BIGINT PRIMARY KEY)").await?;
    let write = client.prepare("INSERT INTO entries VALUES ($1) RETURNING id").await?;
    client
        .batch_execute("DROP TABLE entries; CREATE TABLE entries (id INTEGER PRIMARY KEY)")
        .await?;
    let Err(stale) = client.query(&write, &[&5_i64]).await else {
        return Err("accepted a changed result type".into());
    };
    assert_eq!(stale.code(), Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED));
    assert_eq!(client.query("SELECT id FROM entries", &[]).await?.len(), 0);
    Ok(())
}

/// PostgreSQL parameter numbers start at one and gaps require explicit types.
#[tokio::test]
async fn invariant_missing_parameter_types_fail_without_poisoning_socket() -> TestResult<()> {
    let client = connect().await?;
    for (query, code) in
        [("SELECT $0", "42P02"), ("SELECT $2", "42P18"), ("SELECT 1; SELECT 2", "42601")]
    {
        let Err(e) = client.prepare(query).await else {
            return Err("invalid parameter declaration was accepted".into());
        };
        assert_eq!(e.code().map(tokio_postgres::error::SqlState::code), Some(code));
    }
    let row = client.query_one("SELECT $1::bigint AS value", &[&i64::MIN]).await?;
    assert_eq!(row.try_get::<_, i64>("value")?, i64::MIN);
    Ok(())
}

/// A self-insert observes the statement's original snapshot plus earlier
/// writes in this transaction. Rollback removes the whole result.
#[tokio::test]
async fn invariant_insert_query_uses_the_transaction_read_view() -> TestResult<()> {
    let client = connect().await?;
    client
        .batch_execute("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT DEFAULT 'none')")
        .await?;
    client.batch_execute("BEGIN; INSERT INTO items VALUES (1,'original'),(2,NULL)").await?;
    let write = client
        .prepare("INSERT INTO items(id) SELECT id + $1 FROM items ORDER BY id RETURNING id, name")
        .await?;
    let rows = client.query(&write, &[&10_i64]).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].try_get::<_, i64>(0)?, 11);
    assert_eq!(rows[1].try_get::<_, i64>(0)?, 12);
    assert_eq!(rows[1].try_get::<_, &str>(1)?, "none");
    let count = client.query_one("SELECT count(*) FROM items", &[]).await?;
    assert_eq!(count.try_get::<_, i64>(0)?, 4);
    client.batch_execute("ROLLBACK").await?;
    let count = client.query_one("SELECT count(*) FROM items", &[]).await?;
    assert_eq!(count.try_get::<_, i64>(0)?, 0);
    Ok(())
}

#[tokio::test]
async fn invariant_default_values_use_the_same_identity_reservation() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE items (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name TEXT DEFAULT 'none')").await?;
    let first =
        client.query_one("INSERT INTO items DEFAULT VALUES RETURNING id, name", &[]).await?;
    assert_eq!(first.try_get::<_, i64>(0)?, 1);
    assert_eq!(first.try_get::<_, &str>(1)?, "none");
    let second =
        client.query_one("INSERT INTO items VALUES(DEFAULT, NULL) RETURNING id, name", &[]).await?;
    assert_eq!(second.try_get::<_, i64>(0)?, 2);
    assert_eq!(second.try_get::<_, Option<&str>>(1)?, None);
    Ok(())
}

/// Uniqueness and write quotas apply to a whole source. A failed insert
/// must leave neither primary rows nor secondary entries behind.
#[tokio::test]
async fn invariant_insert_query_rolls_back_the_entire_source() -> TestResult<()> {
    use tokio_postgres::error::SqlState;
    let client = connect().await?;
    client
        .batch_execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, n INTEGER);
         CREATE UNIQUE INDEX items_n ON items(n)",
        )
        .await?;
    let count = client.prepare("SELECT count(*) FROM items").await?;
    let duplicate = "INSERT INTO items SELECT i,1 FROM generate_series(1,2) s(i)";
    let Err(error) = client.execute(duplicate, &[]).await else {
        return Err("accepted duplicate index entries".into());
    };
    assert_eq!(error.code(), Some(&SqlState::UNIQUE_VIOLATION));
    assert_eq!(client.query_one(&count, &[]).await?.try_get::<_, i64>(0)?, 0);

    let limit = i32::try_from(basisdb_sql::MAX_STATEMENT_ROWS)? + 1;
    let source = "SELECT i,i FROM generate_series(1,$1::int) s(i)";
    let rows = client.query(source, &[&limit]).await?;
    assert_eq!(rows.len(), basisdb_sql::MAX_STATEMENT_ROWS + 1);
    let sql = format!("INSERT INTO items {source}");
    let Err(error) = client.execute(&sql, &[&limit]).await else {
        return Err("accepted an oversized source".into());
    };
    assert_eq!(error.code(), Some(&SqlState::PROGRAM_LIMIT_EXCEEDED));
    assert_eq!(client.query_one(&count, &[]).await?.try_get::<_, i64>(0)?, 0);
    assert_eq!(client.execute("INSERT INTO items VALUES (1,1)", &[]).await?, 1);
    Ok(())
}

/// Binary32 rounds at expression and storage boundaries. Mixed arithmetic
/// and the average of a REAL use binary64, while SUM(real) stays binary32.
#[tokio::test]
async fn invariant_floats_preserve_their_wire_width_and_precision() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE samples(x REAL, y DOUBLE PRECISION)").await?;
    let insert = client.prepare("INSERT INTO samples VALUES ($1,$2) RETURNING x,y").await?;
    assert_eq!(insert.params(), &[Type::FLOAT4, Type::FLOAT8]);
    let types =
        client.prepare("SELECT 1::real,1::double precision,1::float(20),1::float(50)").await?;
    let names = types.columns().iter().map(tokio_postgres::Column::name).collect::<Vec<_>>();
    assert_eq!(names, ["float4", "float8", "float4", "float8"]);
    let wide = 16_777_217_f64;
    let narrow = 16_777_216_f32;
    let row = client.query_one(&insert, &[&narrow, &wide]).await?;
    assert_eq!(row.try_get::<_, f32>(0)?.to_bits(), narrow.to_bits());
    assert_eq!(row.try_get::<_, f64>(1)?.to_bits(), wide.to_bits());
    let row = client
        .query_one("SELECT x+1::real,x+1,x+y,abs(-x),x::float8,y::real,round(x) FROM samples", &[])
        .await?;
    for i in [0, 3, 5] {
        assert_eq!(row.try_get::<_, f32>(i)?.to_bits(), narrow.to_bits());
    }
    assert_eq!(row.try_get::<_, f64>(1)?.to_bits(), wide.to_bits());
    assert_eq!(row.try_get::<_, f64>(2)?.to_bits(), (wide + f64::from(narrow)).to_bits());
    for i in [4, 6] {
        assert_eq!(row.try_get::<_, f64>(i)?.to_bits(), f64::from(narrow).to_bits());
    }
    client.batch_execute("INSERT INTO samples VALUES (1,1),(NULL,NULL)").await?;
    let row = client.query_one("SELECT sum(x),avg(x),sum(y),avg(y) FROM samples", &[]).await?;
    assert_eq!(row.try_get::<_, f32>(0)?.to_bits(), narrow.to_bits());
    assert_eq!(row.try_get::<_, f64>(1)?.to_bits(), (wide / 2.0).to_bits());
    assert_eq!(row.try_get::<_, f64>(2)?.to_bits(), (wide + 1.0).to_bits());
    assert_eq!(row.try_get::<_, f64>(3)?.to_bits(), wide.midpoint(1.0).to_bits());
    Ok(())
}

/// A float comparison cannot probe the integer keyspace with float bytes.
/// The residual and the no-index query must select the same rows.
#[tokio::test]
async fn invariant_numeric_comparison_is_independent_of_access_path() -> TestResult<()> {
    let client = connect().await?;
    client
        .batch_execute(
            "CREATE TABLE samples(i INTEGER, x FLOAT4);
        INSERT INTO samples VALUES (1, 0.1),(2,2),(3,3.5),(4,NULL)",
        )
        .await?;
    for before_index in [true, false] {
        if !before_index {
            client
                .batch_execute("CREATE INDEX by_i ON samples(i); CREATE INDEX by_x ON samples(x)")
                .await?;
        }
        for (predicate, expected) in [
            ("i=2::REAL", vec![2]),
            ("i BETWEEN 1.5::float8 AND 3::REAL", vec![2, 3]),
            ("x=0.1", vec![]),
            ("x='0.1'", vec![1]),
            ("x>i", vec![3]),
            ("i IN (1::float8,3::real)", vec![1, 3]),
            ("NOT -CAST(NULL AS INTEGER) BETWEEN NULL AND i / x", vec![]),
        ] {
            let sql = format!("SELECT i FROM samples WHERE {predicate} ORDER BY i");
            let rows = client.query(&sql, &[]).await?;
            let actual =
                rows.iter().map(|row| row.try_get::<_, i32>(0)).collect::<Result<Vec<_>, _>>()?;
            assert_eq!(actual, expected, "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn invariant_float_casts_distinguish_rounding_overflow_and_null() -> TestResult<()> {
    let client = connect().await?;
    for sql in ["SELECT '1e-55'::real", "SELECT '1e+50'::real", "SELECT 3e38::real*2::real"] {
        let Err(error) = client.query(sql, &[]).await else {
            return Err(format!("accepted {sql}").into());
        };
        assert_eq!(
            error.code(),
            Some(&tokio_postgres::error::SqlState::NUMERIC_VALUE_OUT_OF_RANGE),
            "{sql}"
        );
    }
    let row = client
        .query_one(
            "SELECT 2.5::real::int, 3.5::float8::bigint, COALESCE(1,2::float4),
        CASE WHEN true THEN 5 ELSE 1::double precision END,
        sum(x),avg(x),'NaN'::float8 = 'NaN'::real FROM (VALUES(NULL::real)) t(x)",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, i32>(0)?, 2);
    assert_eq!(row.try_get::<_, i64>(1)?, 4);
    assert_eq!(row.try_get::<_, f32>(2)?.to_bits(), 1_f32.to_bits());
    assert_eq!(row.try_get::<_, f64>(3)?.to_bits(), 5_f64.to_bits());
    assert_eq!(row.try_get::<_, Option<f32>>(4)?, None);
    assert_eq!(row.try_get::<_, Option<f64>>(5)?, None);
    assert!(row.try_get::<_, bool>(6)?);
    let rows = client.query("SELECT 1 UNION SELECT 1::real", &[]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].try_get::<_, f32>(0)?.to_bits(), 1_f32.to_bits());
    Ok(())
}

#[tokio::test]
async fn invariant_float_send_matches_postgres_network_bytes() -> TestResult<()> {
    let client = connect().await?;
    let row = client
        .query_one(
            "SELECT float4send('5e-20'::real), float8send($1), @(-3::real), power(3::float8, '2')",
            &[&8.25_f64],
        )
        .await?;
    assert_eq!(row.try_get::<_, Vec<u8>>(0)?, 5e-20_f32.to_be_bytes());
    assert_eq!(row.try_get::<_, Vec<u8>>(1)?, 8.25_f64.to_be_bytes());
    assert_eq!(row.try_get::<_, f32>(2)?.to_bits(), 3_f32.to_bits());
    assert_eq!(row.try_get::<_, f64>(3)?.to_bits(), 9_f64.to_bits());
    Ok(())
}

/// Describing a LIKE expression must infer both input types without
/// capturing the pattern. Each execution uses its own values and escapes.
#[tokio::test]
async fn invariant_prepared_patterns_preserve_text_and_nulls() -> TestResult<()> {
    let client = connect().await?;
    let sql = "SELECT $1 LIKE $2, $1 NOT LIKE $2";
    let read = client.prepare(sql).await?;
    assert_eq!(read.params(), &[Type::TEXT, Type::TEXT]);
    for (value, pattern, expected) in [
        (Some("ä_"), Some(r"_\_"), Some(true)),
        (Some("ä%"), Some(r"_\_"), Some(false)),
        (Some("a%b"), Some(r"a\%b"), Some(true)),
        (Some("a'b"), Some("a'%"), Some(true)),
        (Some("abc"), None, None),
        (None, Some("%"), None),
        (Some("abc"), Some(r"x\"), Some(false)),
        (Some("a"), Some(r"a\"), Some(false)),
        (Some(""), Some(r"%\"), Some(false)),
        (Some("ab"), Some(r"%___\"), Some(false)),
        (Some(r"a\"), Some(r"a\\"), Some(true)),
        (None, Some(r"\"), None),
    ] {
        let row = client.query_one(&read, &[&value, &pattern]).await?;
        assert_eq!(row.try_get::<_, Option<bool>>(0)?, expected);
        assert_eq!(row.try_get::<_, Option<bool>>(1)?, expected.map(|b| !b));
    }
    for pattern in [r"a\", r"%\", r"%___\", r"%___%\"] {
        let Err(error) = client.query(&read, &[&"abc", &pattern]).await else {
            return Err(format!("accepted a dangling escape in {pattern}").into());
        };
        assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::INVALID_ESCAPE_SEQUENCE));
    }
    let Err(error) = client.prepare_typed(sql, &[Type::TEXT, Type::INT4]).await else {
        return Err("accepted an integer pattern".into());
    };
    assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::UNDEFINED_FUNCTION));
    Ok(())
}

/// A failed statement must identify the missing capability on either
/// protocol. In particular, refusing DDL must not leave a partial schema.
#[tokio::test]
async fn invariant_unsupported_features_are_named_and_have_no_effect() -> TestResult<()> {
    let db = connect().await?;
    db.batch_execute(
        "CREATE TABLE items (id integer PRIMARY KEY, n integer);
         INSERT INTO items VALUES (1, 10);
         CREATE VIEW visible AS SELECT id,n FROM items",
    )
    .await?;
    for (sql, feature) in [
        (
            "CREATE TRIGGER touch BEFORE UPDATE ON items FOR EACH ROW
             EXECUTE FUNCTION pg_catalog.suppress_redundant_updates_trigger()",
            "CREATE TRIGGER",
        ),
        ("DROP TRIGGER touch ON items", "DROP TRIGGER"),
        ("CREATE TABLE child (id integer REFERENCES items(id))", "foreign key"),
        ("CREATE TABLE child (id integer, FOREIGN KEY (id) REFERENCES items(id))", "foreign key"),
        ("UPDATE visible SET n = 11 WHERE id = 1 RETURNING n", "view"),
        ("INSERT INTO visible VALUES (2, 20)", "view"),
        ("DELETE FROM visible", "view"),
        ("SELECT pg_try_advisory_xact_lock(7)", "pg_try_advisory_xact_lock"),
        ("SELECT id FROM items ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED", "SKIP LOCKED"),
        ("SELECT id FROM items FOR UPDATE NOWAIT", "NOWAIT"),
    ] {
        for result in [db.batch_execute(sql).await.err(), db.execute(sql, &[]).await.err()] {
            let error = result
                .as_ref()
                .and_then(tokio_postgres::Error::as_db_error)
                .ok_or_else(|| format!("expected a database error for {sql}"))?;
            assert_eq!(
                error.code(),
                &tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED,
                "{sql}: {error}"
            );
            assert!(error.message().contains(feature), "{sql}: {error}");
        }
    }
    db.batch_execute("CREATE TABLE child (id integer)").await?;
    let item = db.query_one("SELECT n FROM items", &[]).await?;
    assert_eq!(item.try_get::<_, i32>(0)?, 10);
    Ok(())
}
