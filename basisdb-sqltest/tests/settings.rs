//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Session settings must agree across protocol paths and transaction scopes.
#![allow(clippy::expect_used)]

use basisdb_sql::kv::Memory;
use basisdb_sql::serve::{Login, serve};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_postgres::{Client, Config, NoTls};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn connect() -> Result<Client> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = Config::new();
    config.host("127.0.0.1").port(listener.local_addr()?.port()).user("archiver").dbname("archive");
    tokio::spawn(serve(listener, Arc::new(Memory::new()), Login::Trust));
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

async fn text(client: &Client, sql: &str) -> Result<String> {
    Ok(client.query_one(sql, &[]).await?.try_get(0)?)
}

async fn refused(client: &Client, sql: &str, code: &str) {
    let error = client.batch_execute(sql).await.expect_err("statement must fail");
    assert_eq!(
        error.code().map(tokio_postgres::error::SqlState::code),
        Some(code),
        "{sql}: {error:?}"
    );
}

#[tokio::test]
async fn empty_search_path_requires_explicit_public_qualification() -> Result<()> {
    let db = connect().await?;
    db.batch_execute("CREATE TABLE items (n INT); INSERT INTO items VALUES (1)").await?;
    let prepared = db.prepare("SELECT n FROM items").await?;
    assert_eq!(text(&db, "SELECT pg_catalog.set_config('search_path', '', false)").await?, "");
    refused(&db, "SELECT n FROM items", "42P01").await;
    let error = db.query(&prepared, &[]).await.expect_err("execute rechecks the path");
    assert_eq!(error.code().map(tokio_postgres::error::SqlState::code), Some("42P01"));
    refused(&db, "CREATE TABLE unqualified (n INT)", "3F000").await;
    refused(&db, "DROP TABLE items", "42P01").await;
    db.batch_execute(
        "CREATE TABLE public.more (n INT); INSERT INTO public.more SELECT n FROM public.items",
    )
    .await?;
    assert_eq!(
        db.query_one("WITH items AS (SELECT 2 AS n) SELECT n FROM items", &[])
            .await?
            .try_get::<_, i32>(0)?,
        2
    );
    assert_eq!(db.query_one("SELECT n FROM public.more", &[]).await?.try_get::<_, i32>(0)?, 1);
    db.batch_execute("RESET search_path").await?;
    assert_eq!(db.query_one(&prepared, &[]).await?.try_get::<_, i32>(0)?, 1);
    Ok(())
}

#[tokio::test]
async fn config_calls_publish_only_when_their_statement_succeeds() -> Result<()> {
    let db = connect().await?;
    let show = "SHOW search_path";
    assert_eq!(text(&db, show).await?, r#""$user", public"#);
    db.batch_execute("BEGIN; SET search_path TO public; SET LOCAL search_path TO pg_catalog")
        .await?;
    assert_eq!(text(&db, show).await?, "pg_catalog");
    db.batch_execute("COMMIT").await?;
    assert_eq!(text(&db, show).await?, "public");
    db.batch_execute("BEGIN; SELECT set_config('search_path','',false)").await?;
    assert_eq!(text(&db, "SELECT current_setting('search_path')").await?, "");
    db.batch_execute("ROLLBACK").await?;
    assert_eq!(text(&db, show).await?, "public");
    refused(
        &db,
        "SELECT set_config('search_path', '', false) FROM (VALUES (1), (2)) AS t(n)",
        "0A000",
    )
    .await;
    assert_eq!(text(&db, show).await?, "public");
    db.batch_execute("RESET ALL").await?;
    assert_eq!(text(&db, show).await?, r#""$user", public"#);
    Ok(())
}

#[tokio::test]
async fn dump_settings_advertise_only_supported_values() -> Result<()> {
    let db = connect().await?;
    db.batch_execute(
        "SET standard_conforming_strings = on; SET DATESTYLE = ISO;
        SET INTERVALSTYLE = POSTGRES; SET extra_float_digits TO 3;
        SET synchronize_seqscans TO off; SET statement_timeout = 0;
        SET lock_timeout = 0; SET idle_in_transaction_session_timeout = 0;
        SET row_security = off",
    )
    .await?;
    assert!(
        !db.query_one("SELECT pg_catalog.pg_is_in_recovery()", &[]).await?.try_get::<_, bool>(0)?
    );
    assert_eq!(text(&db, "SHOW extra_float_digits").await?, "3");
    assert_eq!(text(&db, "SELECT current_setting('row_security')").await?, "off");
    assert_eq!(
        db.query_one("SELECT current_setting('unknown',true)", &[])
            .await?
            .try_get::<_, Option<String>>(0)?,
        None
    );
    refused(&db, "SELECT current_setting('unknown')", "42704").await;
    refused(&db, "SET statement_timeout = 5", "22023").await;
    refused(&db, "SET standard_conforming_strings = off", "22023").await;
    refused(&db, "SELECT set_config('search_path', 'public,,broken',false)", "22023").await;
    Ok(())
}

#[tokio::test]
async fn a_catalog_setting_can_restrict_views_without_hiding_metadata() -> Result<()> {
    let db = connect().await?;
    db.batch_execute(
        "CREATE TABLE public.t(id INT); CREATE VIEW public.v AS SELECT id FROM public.t",
    )
    .await?;
    let query = "SELECT set_config(name, 'view, foreign-table', false)
        FROM pg_settings WHERE name='restrict_nonsystem_relation_kind'";
    assert_eq!(text(&db, query).await?, "view, foreign-table");
    refused(&db, "SELECT * FROM public.v", "0A000").await;
    assert_eq!(
        text(&db, "SELECT setting FROM pg_settings WHERE name='restrict_nonsystem_relation_kind'")
            .await?,
        "view, foreign-table"
    );
    db.batch_execute("RESET restrict_nonsystem_relation_kind; SET search_path TO ''").await?;
    db.batch_execute("SELECT * FROM public.v").await?;
    refused(&db, "SELECT * FROM v", "42P01").await;
    Ok(())
}

#[tokio::test]
async fn set_config_local_is_scoped_and_nested_side_effects_are_rejected() -> Result<()> {
    let db = connect().await?;
    db.batch_execute("BEGIN").await?;
    assert_eq!(text(&db, "SELECT set_config('row_security', 'off', true)").await?, "off");
    assert_eq!(text(&db, "SHOW row_security").await?, "off");
    db.batch_execute("COMMIT").await?;
    assert_eq!(text(&db, "SHOW row_security").await?, "on");
    refused(&db, "SELECT 1 WHERE set_config('row_security','off',false) = 'off'", "0A000").await;
    refused(
        &db,
        "SELECT set_config('row_security','on',false)
        WHERE set_config('row_security','off',false) = 'on'",
        "0A000",
    )
    .await;
    assert_eq!(text(&db, "SHOW row_security").await?, "on");
    Ok(())
}

#[tokio::test]
async fn path_lists_distinguish_quoted_names_from_configuration_strings() -> Result<()> {
    let db = connect().await?;
    db.batch_execute("CREATE TABLE public.items(id INT); SET search_path TO 'public, pg_catalog'")
        .await?;
    refused(&db, "SELECT * FROM items", "42P01").await;
    db.batch_execute("SET search_path TO public, pg_catalog").await?;
    assert_eq!(text(&db, "SHOW search_path").await?, "public, pg_catalog");
    db.batch_execute("SELECT * FROM items").await?;
    let query = "SELECT set_config('search_path','$user, public',false)";
    assert_eq!(text(&db, query).await?, "$user, public");
    db.batch_execute("SELECT * FROM items").await?;
    db.batch_execute("SET search_path TO ''").await?;
    refused(&db, "INSERT INTO items VALUES (1)", "42P01").await;
    db.batch_execute("INSERT INTO public.items VALUES (1); ALTER TABLE public.items ADD COLUMN v TEXT; CREATE INDEX by_id ON public.items(id)").await?;
    db.batch_execute("DROP INDEX public.by_id; DROP TABLE public.items").await?;
    Ok(())
}
