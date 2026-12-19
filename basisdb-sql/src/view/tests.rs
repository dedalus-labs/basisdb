//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! A stored view preserves creation-time literals and resolves session
//! operations and base data at read time.
#![allow(clippy::expect_used, clippy::panic)]

use basisdb_mvcc::Value::{self, Int, Str};

use crate::kv::Memory;
use crate::serve::ServeError;
use crate::session::{Output, execute};
use crate::settings::{ACTIVE, Settings};

async fn run(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let statements = crate::parse(sql).expect(sql);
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
async fn local_zone_belongs_to_the_reader_but_the_instant_is_bound_once() {
    let db = Memory::new();
    let sql = "CREATE VIEW instants AS
        SELECT TIMESTAMP WITH TIME ZONE '1970-01-01 00:00' AT LOCAL AS wall,
               timezone(TIMESTAMP '1970-01-01 00:00') AS instant";
    let tokyo = Settings { zone: "Asia/Tokyo".into(), ..Settings::default() };
    ACTIVE.scope(tokyo.clone(), run(&db, sql)).await.expect("create");
    let hour = 3_600_000_000_i64;
    let query = "SELECT wall, instant FROM instants";
    assert_eq!(rows(&db, query).await, vec![vec![Int(-9 * hour), Int(0)]]);
    assert_eq!(ACTIVE.scope(tokyo, rows(&db, query)).await, vec![vec![Int(0), Int(-9 * hour)]]);
    let text = " SELECT ('1969-12-31 15:00:00+00'::timestamp with time zone AT LOCAL) AS wall,\n    timezone('1970-01-01 00:00:00'::timestamp without time zone) AS instant;";
    assert_eq!(
        rows(&db, "SELECT pg_get_viewdef('instants', true)").await,
        vec![vec![Str(text.into())]]
    );
}

#[tokio::test]
async fn a_view_freezes_the_projection_and_tracks_new_rows() {
    let db = Memory::new();
    run(&db, "CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT)").await.expect("table");
    run(&db, "CREATE VIEW labels AS SELECT * FROM samples").await.expect("view");
    run(&db, "ALTER TABLE samples ADD COLUMN revision INTEGER").await.expect("alter");
    run(&db, "INSERT INTO samples VALUES (2, 'two', 10)").await.expect("write");
    assert_eq!(rows(&db, "SELECT * FROM labels").await, vec![vec![Int(2), Str("two".into())]]);
    rejected(&db, "INSERT INTO labels VALUES (1, 'one')", "55000").await;
    rejected(&db, "DROP TABLE samples", "2BP01").await;
    rejected(&db, "CREATE TABLE labels(n INTEGER)", "42P07").await;
    run(&db, "DROP VIEW labels").await.expect("drop view");
    run(&db, "DROP TABLE samples").await.expect("drop table");
    rejected(&db, "SELECT * FROM labels", "42P01").await;
}

#[tokio::test]
async fn views_quote_data_and_refuse_unsupported_or_ambiguous_definitions() {
    let db = Memory::new();
    let sql = r#"CREATE VIEW names AS SELECT 'it''s quoted' AS "a""b""#;
    run(&db, sql).await.expect("create");
    let text = r#" SELECT 'it''s quoted'::text AS "a""b";"#;
    assert_eq!(
        rows(&db, "SELECT definition FROM pg_catalog.pg_views").await,
        vec![vec![Str(text.into())]]
    );
    assert_eq!(
        rows(&db, r#"SELECT "a""b" FROM names"#).await,
        vec![vec![Str("it's quoted".into())]]
    );
    rejected(&db, "CREATE VIEW bad AS SELECT * FROM bad", "42P01").await;
    rejected(&db, "CREATE VIEW bad AS SELECT 1 AS a, 2 AS a", "42701").await;
    rejected(&db, "CREATE VIEW bad AS SELECT (SELECT 1) AS n", "0A000").await;
    rejected(&db, "CREATE VIEW bad AS SELECT 2 AS n WHERE false", "0A000").await;
    rejected(&db, "SELECT * FROM bad", "42P01").await;
}

#[tokio::test]
async fn a_drop_requires_the_matching_object_kind() {
    let db = Memory::new();
    run(&db, "CREATE TABLE documents(id INTEGER)").await.expect("table");
    run(&db, "INSERT INTO documents VALUES (9)").await.expect("insert");
    rejected(&db, "DROP VIEW IF EXISTS documents", "42809").await;
    run(&db, "CREATE VIEW cards AS SELECT id FROM documents").await.expect("view");
    rejected(&db, "DROP TABLE IF EXISTS cards", "42809").await;
    assert_eq!(rows(&db, "SELECT * FROM cards").await, vec![vec![Int(9)]]);
    run(&db, "DROP VIEW cards").await.expect("drop view");
    assert_eq!(rows(&db, "SELECT * FROM documents").await, vec![vec![Int(9)]]);
}

#[tokio::test]
async fn a_column_named_after_a_literal_stays_a_column() {
    let db = Memory::new();
    run(&db, r#"CREATE TABLE raw_data("true" INTEGER, "null" TEXT)"#).await.expect("table");
    run(&db, "INSERT INTO raw_data VALUES (2, 'hello')").await.expect("row");
    run(&db, "CREATE VIEW literal_names AS SELECT * FROM raw_data").await.expect("view");
    assert_eq!(
        rows(&db, "SELECT * FROM literal_names").await,
        vec![vec![Int(2), Str("hello".into())]]
    );
}

#[tokio::test]
async fn catalog_joins_views_to_their_attributes_and_definition_by_oid() {
    let db = Memory::new();
    run(&db, "CREATE VIEW cards AS SELECT 7 AS id").await.expect("view");
    let sql = "SELECT c.relkind, a.attname, pg_get_viewdef('cards'::regclass)
               FROM pg_class c JOIN pg_attribute a ON c.oid=a.attrelid
               WHERE c.relname='cards'";
    assert_eq!(
        rows(&db, sql).await,
        vec![vec![Str("v".into()), Str("id".into()), Str(" SELECT 7 AS id;".into())]]
    );
}

#[tokio::test]
async fn view_predicates_retain_three_valued_logic_and_remain_read_only() {
    let db = Memory::new();
    run(&db, "CREATE TABLE data(id INTEGER, label TEXT)").await.expect("table");
    run(&db, "INSERT INTO data VALUES (1,'live'), (2,'archived'), (NULL,'live')")
        .await
        .expect("rows");
    run(
        &db,
        "CREATE VIEW active AS SELECT id FROM data d
            WHERE (d.id > 0 AND d.label <> 'archived') OR d.label IS NULL",
    )
    .await
    .expect("view");
    assert_eq!(rows(&db, "SELECT id FROM active").await, vec![vec![Int(1)]]);
    run(&db, "INSERT INTO data VALUES (3, NULL)").await.expect("row");
    assert_eq!(
        rows(&db, "SELECT id FROM active ORDER BY id").await,
        vec![vec![Int(1)], vec![Int(3)]]
    );
    for sql in ["INSERT INTO active VALUES (5)", "DELETE FROM active", "UPDATE active SET id=8"] {
        rejected(&db, sql, "55000").await;
    }
    run(&db, "DROP VIEW active").await.expect("drop");
    rejected(&db, "DROP VIEW active", "42P01").await;
    run(&db, "DROP VIEW IF EXISTS active").await.expect("already gone");
    assert_eq!(rows(&db, "SELECT count(*) FROM data").await, vec![vec![Int(4)]]);
}

#[tokio::test]
async fn invalid_stored_queries_cannot_expand_the_view_grammar() {
    use crate::kv::Kv;
    use crate::write::{Batch, Plan};

    let db = Memory::new();
    let snapshot = db.snapshot().await.expect("snapshot");
    let mut batch = Batch::default();
    let mut plan = Plan::new(&*snapshot, &mut batch, false);
    for sql in [
        "SELECT 1; SELECT 2",
        "SELECT * FROM bad",
        "SELECT (SELECT 2) AS n",
        "SELECT pg_sleep(1) AS n",
    ] {
        let value = Value::List(vec![Value::Null, Str(sql.into())]);
        plan.put(super::key("bad"), value, None);
        assert!(super::lookup(&mut plan, "bad").is_err(), "{sql}");
    }
}

#[tokio::test]
async fn hidden_sort_keys_do_not_turn_into_output_aliases() {
    let db = Memory::new();
    run(&db, "CREATE TABLE ranks(label TEXT, score INTEGER)").await.expect("table");
    run(&db, "INSERT INTO ranks VALUES ('north', 2), ('south', 1), ('west', NULL)")
        .await
        .expect("rows");
    run(&db,"CREATE VIEW ranking AS SELECT label AS score FROM ranks ORDER BY ranks.score DESC NULLS LAST").await.expect("view");
    assert_eq!(
        rows(&db, "SELECT * FROM ranking").await,
        vec![vec![Str("north".into())], vec![Str("south".into())], vec![Str("west".into())]]
    );
}

#[tokio::test]
async fn a_nested_view_tracks_its_source_and_prevents_a_dangling_dependency() {
    let db = Memory::new();
    run(&db, "CREATE TABLE scores(id INTEGER, grade FLOAT)").await.expect("table");
    run(&db, "CREATE VIEW passing AS SELECT id, grade FROM scores WHERE grade >= 82.5")
        .await
        .expect("first view");
    run(&db, "CREATE VIEW selected AS SELECT id FROM passing WHERE id IN (1, 2, 3)")
        .await
        .expect("nested view");
    run(&db, "INSERT INTO scores VALUES (1, 82.49), (2, 82.5), (3, 91), (4, 95)")
        .await
        .expect("data");
    rejected(&db, "DROP VIEW passing", "2BP01").await;
    rejected(&db, "DROP TABLE scores", "2BP01").await;
    assert_eq!(
        rows(&db, "SELECT id FROM selected ORDER BY id").await,
        vec![vec![Int(2)], vec![Int(3)]]
    );
    run(&db, "DROP VIEW selected").await.expect("nested drop");
    run(&db, "DROP VIEW passing").await.expect("parent drop");
    run(&db, "DROP TABLE scores").await.expect("base drop");
}

#[tokio::test]
async fn membership_subqueries_stay_within_the_declared_source() {
    let db = Memory::new();
    run(&db, "CREATE TABLE readings(id INTEGER, n FLOAT)").await.expect("table");
    run(&db, "INSERT INTO readings VALUES (1, 9.5), (2, 2.5), (3, NULL)").await.expect("data");
    run(
        &db,
        "CREATE VIEW subset AS SELECT id FROM readings
        WHERE id IN (SELECT id FROM readings WHERE n BETWEEN 2.45 AND 4.0 OR n IN (9.5, 8.5))",
    )
    .await
    .expect("view");
    assert_eq!(
        rows(&db, "SELECT id FROM subset ORDER BY id").await,
        vec![vec![Int(1)], vec![Int(2)]]
    );
    rejected(
        &db,
        "CREATE VIEW other AS SELECT id FROM readings WHERE id IN (SELECT id FROM subset)",
        "42P01",
    )
    .await;
}

#[tokio::test]
async fn a_cycle_in_stored_metadata_is_a_corrupt_descriptor() {
    use crate::kv::Kv;
    use crate::rows::RowError;
    use crate::write::{Batch, Plan};

    let db = Memory::new();
    let snapshot = db.snapshot().await.expect("snapshot");
    let mut batch = Batch::default();
    let mut plan = Plan::new(&*snapshot, &mut batch, false);
    for (name, parent) in [("a", "b"), ("b", "a")] {
        let query = format!("SELECT x FROM {parent}");
        let value = Value::List(vec![Str(parent.into()), Str(query)]);
        plan.put(super::key(name), value, None);
    }
    assert!(matches!(super::lookup(&mut plan, "a"), Err(RowError::Corrupt(_))));
}
