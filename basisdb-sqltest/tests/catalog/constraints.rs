//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Unique violations identify the index that rejected the proposed row.

use super::{TestResult, connect};

#[tokio::test]
async fn invariant_unique_violations_describe_the_conflicting_index() -> TestResult<()> {
    let client = connect().await?;
    client
        .batch_execute(
            r#"CREATE TABLE seats (id integer, label text, zone integer, PRIMARY KEY(label, id));
            CREATE UNIQUE INDEX "seatZone" ON seats (zone, label);
            INSERT INTO seats VALUES (1, 'West', 4);
            CREATE TABLE rooms ("Room Name" text PRIMARY KEY, floor_num integer UNIQUE);
            INSERT INTO rooms VALUES ('red', 10)"#,
        )
        .await?;
    for (sql, table, name, detail) in [
        (
            "INSERT INTO seats VALUES (1, 'West', 2)",
            "seats",
            "seats_pkey",
            "Key (label, id)=(West, 1) already exists.",
        ),
        (
            "INSERT INTO seats VALUES (2, 'West', 4)",
            "seats",
            "seatZone",
            "Key (zone, label)=(4, West) already exists.",
        ),
        (
            "INSERT INTO rooms VALUES ('red', 11)",
            "rooms",
            "rooms_pkey",
            r#"Key ("Room Name")=(red) already exists."#,
        ),
        (
            "INSERT INTO rooms VALUES ('blue', 10)",
            "rooms",
            "rooms_floor_num_key",
            "Key (floor_num)=(10) already exists.",
        ),
    ] {
        for error in [client.batch_execute(sql).await.err(), client.execute(sql, &[]).await.err()] {
            let error = error
                .as_ref()
                .and_then(tokio_postgres::Error::as_db_error)
                .ok_or("expected a database error")?;
            assert_eq!(error.code().code(), "23505", "{sql}: {error}");
            assert_eq!(
                error.message(),
                format!(r#"duplicate key value violates unique constraint "{name}""#)
            );
            assert_eq!(error.detail(), Some(detail));
            assert_eq!(error.table(), Some(table));
            assert_eq!(error.constraint(), Some(name));
        }
    }
    Ok(())
}
