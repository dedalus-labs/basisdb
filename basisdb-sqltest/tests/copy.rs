//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! COPY through the PostgreSQL client, including transaction and error paths.

use std::sync::Arc;

use basisdb_sql::kv::Memory;
use basisdb_sql::serve::{Login, serve};
use futures::{SinkExt, TryStreamExt, pin_mut};
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn connect() -> Result<Client> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("postgres://tester@{}/test", listener.local_addr()?);
    tokio::spawn(serve(listener, Arc::new(Memory::new()), Login::Trust));
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(connection);
    client
        .batch_execute(
            "CREATE TABLE sample(id BIGINT PRIMARY KEY, note TEXT, mask BIT(4) DEFAULT B'0101')",
        )
        .await?;
    Ok(client)
}

async fn import(
    client: &Client,
    data: &'static [u8],
) -> std::result::Result<u64, tokio_postgres::Error> {
    let sink = client.copy_in("COPY sample (note, id) FROM STDIN").await?;
    pin_mut!(sink);
    for chunk in data.chunks(2) {
        sink.send(chunk).await?;
        sink.flush().await?;
    }
    sink.finish().await
}

async fn export(client: &Client, sql: &str) -> Result<Vec<u8>> {
    let stream = client.copy_out(sql).await?;
    pin_mut!(stream);
    let mut output = Vec::new();
    while let Some(row) = stream.try_next().await? {
        output.extend_from_slice(&row);
    }
    Ok(output)
}

#[tokio::test]
async fn invariant_copy_round_trips_nulls_defaults_and_escapes() -> Result<()> {
    let db = connect().await?;
    let data = b"a\xc3\xa9\\t\\n\\\\\t1\n\\N\t2\n\\\\N\t3\n";
    assert_eq!(3, import(&db, data).await?);
    let out = export(&db, "COPY (SELECT note, id FROM sample ORDER BY id) TO STDOUT").await?;
    assert_eq!(data.as_slice(), out);
    let masks = export(&db, "COPY sample(mask) TO STDOUT").await?;
    assert_eq!(b"0101\n0101\n0101\n", masks.as_slice());
    Ok(())
}

#[tokio::test]
async fn invariant_copy_is_atomic_and_obeys_rollback() -> Result<()> {
    let db = connect().await?;
    db.batch_execute("BEGIN").await?;
    assert_eq!(1, import(&db, b"one\t1\n").await?);
    let out = export(&db, "COPY sample TO STDOUT").await?;
    assert_eq!(b"1\tone\t0101\n", out.as_slice());
    db.batch_execute("ROLLBACK").await?;
    for (data, expected) in [
        (b"one\t1\ntwo\t1\n".as_slice(), "23505"),
        (b"one\t1\ntwo\n".as_slice(), "22P04"),
        (b"one\t1\n\\x00\t2\n".as_slice(), "22021"),
    ] {
        let error = import(&db, data).await.err().ok_or("invalid load succeeded")?;
        assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some(expected));
        if expected == "23505" {
            let violation = error.as_db_error().ok_or("expected a database error")?;
            assert_eq!(violation.constraint(), Some("sample_pkey"));
            assert_eq!(violation.detail(), Some("Key (id)=(1) already exists."));
        }
        let count: i64 = db.query_one("SELECT count(*) FROM sample", &[]).await?.try_get(0)?;
        assert_eq!(count, 0);
    }
    Ok(())
}

#[tokio::test]
async fn invariant_aborted_input_never_publishes_a_prefix() -> Result<()> {
    static PIECE: [u8; 32 * 1024] = [b'a'; 32 * 1024];
    let db = connect().await?;
    {
        let mut sink = Box::pin(db.copy_in("COPY sample(id, note) FROM STDIN").await?);
        sink.send(b"1\tunfinished\n".as_slice()).await?;
        sink.flush().await?;
        // Dropping the unfinished sink sends CopyFail before the next query.
    }
    assert_eq!(export(&db, "COPY sample TO STDOUT").await?, b"");
    let mut sink = Box::pin(db.copy_in("COPY sample(id, note) FROM STDIN").await?);
    for _ in 0..33 {
        sink.send(PIECE.as_slice()).await?;
    }
    let error = sink.as_mut().finish().await.err().ok_or("oversized load succeeded")?;
    assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("54000"));
    assert_eq!(import(&db, b"done\t1\n").await?, 1);
    Ok(())
}

/// The socket's transaction owns SET LOCAL across queries and COPY. A
/// COMMIT keeps the last session-wide SET, and a ROLLBACK undoes it too.
#[tokio::test]
async fn invariant_local_timezone_ends_with_its_transaction() -> Result<()> {
    let db = connect().await?;
    let query = "COPY (SELECT to_char(timestamptz '2000-01-01 00:00:00 UTC', 'OF')) TO STDOUT";
    db.batch_execute("SET timezone='00:30'").await?;
    assert_eq!(export(&db, query).await?, b"-00:30\n");
    db.batch_execute("BEGIN; SET timezone = '-04:15'").await?;
    db.execute("SET LOCAL TIME ZONE 'UTC'", &[]).await?;
    assert_eq!(import(&db, b"pending\t1\n").await?, 1);
    assert_eq!(export(&db, query).await?, b"+00\n");
    db.batch_execute("COMMIT").await?;
    assert_eq!(export(&db, query).await?, b"+04:15\n");
    db.batch_execute("BEGIN; SET timezone = 2.5").await?;
    assert_eq!(export(&db, query).await?, b"+02:30\n");
    db.batch_execute("ROLLBACK").await?;
    assert_eq!(export(&db, query).await?, b"+04:15\n");
    Ok(())
}

/// A temporary relation must never redirect COPY to a permanent namesake.
#[tokio::test]
async fn protect_shadowed_copy_destinations() -> Result<()> {
    let db = connect().await?;
    db.batch_execute("CREATE TEMP TABLE sample(id BIGINT, note TEXT)").await?;
    assert_eq!(import(&db, b"private\t42\n").await?, 1);
    assert_eq!(export(&db, "COPY sample TO STDOUT").await?, b"42\tprivate\n");
    db.batch_execute("DROP TABLE sample").await?;
    assert_eq!(export(&db, "COPY sample TO STDOUT").await?, b"");
    Ok(())
}
