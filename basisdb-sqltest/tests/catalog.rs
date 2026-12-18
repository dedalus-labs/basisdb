//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Exercise virtual PostgreSQL relations over the same transactional view
//! as user queries. Identifiers returned by `pg_class` must connect all views.

#[path = "catalog/constraints.rs"]
mod constraints;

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

/// Real schemas, column metadata and indexes appear and disappear with DDL.
#[tokio::test]
async fn invariant_metadata_tracks_uncommitted_ddl_and_rollback() -> TestResult<()> {
    let client = connect().await?;
    let lookup = client
        .prepare(
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'
        AND c.relname OPERATOR(pg_catalog.~) $1 COLLATE pg_catalog.default
        AND pg_table_is_visible(c.oid) ORDER BY c.relname",
        )
        .await?;
    let pattern = "^item";
    assert_eq!(client.query(&lookup, &[&pattern]).await?.len(), 0);
    client
        .batch_execute(
            "BEGIN;
        CREATE TABLE items(id BIGINT PRIMARY KEY, code BIT VARYING(5) DEFAULT B'0101');
        CREATE UNIQUE INDEX items_code ON items (code)",
        )
        .await?;
    let objects = client.query(&lookup, &[&pattern]).await?;
    assert_eq!(objects.len(), 3);
    assert_eq!(objects[0].try_get::<_, String>(1)?, "items");
    let oid = objects[0].try_get::<_, u32>(0)?;
    let columns = client
        .query(
            "SELECT a.attname, pg_catalog.format_type(a.atttypid,a.atttypmod),
        (SELECT pg_get_expr(adbin,adrelid,true) FROM pg_attrdef d
          WHERE d.adrelid=a.attrelid AND d.adnum=a.attnum), a.attnotnull
        FROM pg_catalog.pg_attribute a WHERE a.attrelid=$1 ORDER BY a.attnum",
            &[&oid],
        )
        .await?;
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].try_get::<_, String>(1)?, "bigint");
    assert!(columns[0].try_get::<_, bool>(3)?);
    assert_eq!(columns[1].try_get::<_, String>(1)?, "bit varying(5)");
    assert_eq!(columns[1].try_get::<_, String>(2)?, "'0101'::\"bit\"");
    let constraint = client
        .query_one(
            "SELECT pg_get_constraintdef(oid, true) FROM pg_constraint WHERE conrelid = $1",
            &[&oid],
        )
        .await?;
    assert_eq!(constraint.try_get::<_, String>(0)?, "PRIMARY KEY (id)");
    client.batch_execute("DROP INDEX items_code").await?;
    assert_eq!(client.query(&lookup, &[&pattern]).await?.len(), 2);
    client.batch_execute("ROLLBACK").await?;
    assert_eq!(client.query(&lookup, &[&pattern]).await?.len(), 0);
    Ok(())
}

/// Set-valued projections must honor descending bounds, calendar steps,
/// and a finite prefix even when the stop value is infinite.
#[tokio::test]
async fn invariant_series_apply_prefix_before_materialization() -> TestResult<()> {
    let client = connect().await?;
    let rows = client.query("SELECT generate_series(9,1,-2) LIMIT 2 OFFSET 1", &[]).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].try_get::<_, i32>(0)?, 7);
    assert_eq!(rows[1].try_get::<_, i32>(0)?, 5);
    let row = client
        .query_one(
            "SELECT count(*) FROM (SELECT generate_series(
        TIMESTAMP '2020-01-01', TIMESTAMP 'infinity', INTERVAL '1 month') LIMIT 7) x",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, i64>(0)?, 7);
    let row = client
        .query_one(
            "SELECT count(*) FROM generate_series(
        TIMESTAMPTZ '2021-12-31 23:00+00', TIMESTAMPTZ '2020-12-31 23:00+00',
        INTERVAL '-1 month', 'Europe/Warsaw') s",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, i64>(0)?, 13);
    let row = client
        .query_one("SELECT string_agg(name, ',') FROM (VALUES ('x'),(NULL),('z')) t(name)", &[])
        .await?;
    assert_eq!(row.try_get::<_, String>(0)?, "x,z");
    Ok(())
}

/// Earlier CTEs can feed later CTEs. Reusing a volatile result must read
/// the same value twice, while another execution recomputes that value.
#[tokio::test]
async fn invariant_common_tables_are_scoped_to_one_execution() -> TestResult<()> {
    let client = connect().await?;
    let sql = "WITH v(n) AS (VALUES (1), (2), (3)), chosen AS
        (SELECT n FROM v WHERE n > $1) SELECT n FROM chosen ORDER BY n";
    let stmt = client.prepare(sql).await?;
    let rows = client.query(&stmt, &[&1_i32]).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].try_get::<_, i32>(0)?, 2);
    let value = client
        .query_one(
            "WITH v AS (SELECT gen_random_uuid() AS id)
        SELECT a.id = b.id FROM v a CROSS JOIN v b",
            &[],
        )
        .await?;
    assert!(value.try_get::<_, bool>(0)?);
    let scalar =
        client.query_one("SELECT v = v::bytea::uuid FROM gen_random_uuid() v", &[]).await?;
    assert!(scalar.try_get::<_, bool>(0)?);
    let Err(error) = client.prepare("SELECT n FROM v").await else {
        return Err("CTE escaped statement scope".into());
    };
    assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE));
    Ok(())
}

/// EXPLAIN must plan without evaluating even an invalid row expression.
/// An available selective index changes both the plan and the executor.
#[tokio::test]
async fn invariant_explain_uses_the_executor_access_path() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT); INSERT INTO items VALUES (1,'x')").await?;
    let sql = "EXPLAIN (COSTS OFF) SELECT 1/0 FROM items WHERE code = 'x'";
    let rows = client.query(sql, &[]).await?;
    assert_eq!(rows[0].try_get::<_, String>("QUERY PLAN")?, "Seq Scan on items");
    client.batch_execute("CREATE INDEX by_code ON items(code)").await?;
    let rows = client.query(sql, &[]).await?;
    assert_eq!(rows[0].try_get::<_, String>(0)?, "Index Scan using by_code on items");
    Ok(())
}

/// A window appends one slot per input row. Its local order does not
/// replace the enclosing ORDER BY, and NULL inputs retain their positions.
#[tokio::test]
async fn invariant_window_offsets_stay_inside_each_partition() -> TestResult<()> {
    let client = connect().await?;
    let result = client
        .query(
            "WITH t(team,n) AS (VALUES ('a',2), ('b',1), ('a',3), ('a',NULL))
      SELECT team, n, row_number() OVER (PARTITION BY team ORDER BY n),
             lag(n) OVER (PARTITION BY team ORDER BY n),
             lead(n,1,0) OVER (PARTITION BY team ORDER BY n)
      FROM t ORDER BY team,n",
            &[],
        )
        .await?;
    let expect =
        [(1, None, Some(3)), (2, Some(2), None), (3, Some(3), Some(0)), (1, None, Some(0))];
    assert_eq!(result.len(), expect.len());
    for (row, (number, prev, next)) in result.iter().zip(expect) {
        assert_eq!(row.try_get::<_, i64>(2)?, number);
        assert_eq!(row.try_get::<_, Option<i32>>(3)?, prev);
        assert_eq!(row.try_get::<_, Option<i32>>(4)?, next);
    }
    Ok(())
}

/// Ordered array inputs use the same sort and NULL policy as SELECT.
#[tokio::test]
async fn invariant_ordered_aggregates_preserve_nulls_and_types() -> TestResult<()> {
    let client = connect().await?;
    let row = client
        .query_one(
            "WITH t(k,v) AS (VALUES (2,'z'),(3,NULL),(1,'A'))
        SELECT array_agg(k ORDER BY v COLLATE \"C\"), array_agg(v ORDER BY k DESC) FROM t",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, Vec<i32>>(0)?, [1, 2, 3]);
    assert_eq!(
        row.try_get::<_, Vec<Option<String>>>(1)?,
        [None, Some("z".into()), Some("A".into())]
    );
    let empty =
        client.query_one("SELECT array_agg(n) FROM (VALUES (1)) t(n) WHERE false", &[]).await?;
    assert_eq!(empty.try_get::<_, Option<Vec<i32>>>(0)?, None);
    let mean = client
        .simple_query(
            "SELECT avg(v) FROM (VALUES (INTERVAL '2 days'), (NULL), (INTERVAL '4 days')) t(v)",
        )
        .await?;
    let Some(text) = mean.iter().find_map(|msg| match msg {
        tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
        _ => None,
    }) else {
        return Err("missing interval average".into());
    };
    assert_eq!(text, "3 days");
    Ok(())
}

/// Index attributes use key order. Index deparsing can return one key
/// independently of the table's column position or the sort direction.
#[tokio::test]
async fn invariant_index_attributes_follow_declared_key_order() -> TestResult<()> {
    let client = connect().await?;
    client
        .batch_execute(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER);
         CREATE UNIQUE INDEX items_n ON items(n DESC, id)",
        )
        .await?;
    let rows = client
        .query(
            "SELECT a.attname, pg_get_indexdef(c.oid,a.attnum,true),a.attnotnull
         FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
         WHERE c.relname='items_n' ORDER BY a.attnum",
            &[],
        )
        .await?;
    assert_eq!(rows.len(), 2);
    for (row, expected) in rows.iter().zip(["n", "id"]) {
        assert_eq!(row.try_get::<_, String>(0)?, expected);
        assert_eq!(row.try_get::<_, String>(1)?, expected);
        assert!(!row.try_get::<_, bool>(2)?);
    }
    Ok(())
}

/// EXPLAIN renders temporal constants with the active session date style.
#[tokio::test]
async fn invariant_explain_respects_temporal_settings() -> TestResult<()> {
    let client = connect().await?;
    client
        .batch_execute(
            "SET DateStyle TO 'Postgres, MDY'; CREATE TABLE moments(t TIMESTAMPTZ PRIMARY KEY)",
        )
        .await?;
    let rows = client
        .query(
            "EXPLAIN (COSTS OFF) SELECT * FROM moments
         WHERE t AT TIME ZONE 'utc' = '2017-01-18 00:00'",
            &[],
        )
        .await?;
    assert_eq!(rows[0].try_get::<_, String>(0)?, "Seq Scan on moments");
    assert_eq!(
        rows[1].try_get::<_, String>(0)?,
        "  Filter: ((t AT TIME ZONE 'utc'::text) = 'Wed Jan 18 00:00:00 2017'::timestamp without time zone)"
    );
    Ok(())
}

/// The virtual catalog, regclass lookup and binary wire all expose the
/// same PostgreSQL bootstrap object identifiers.
#[tokio::test]
async fn invariant_catalog_oids_link_classes_and_attributes() -> TestResult<()> {
    let client = connect().await?;
    let lookup = client
        .prepare(
            "SELECT c.oid, c.oid::bigint, c.relname, n.nspname
         FROM pg_catalog.pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
         WHERE c.oid = $1",
        )
        .await?;
    assert_eq!(lookup.params(), &[tokio_postgres::types::Type::OID]);
    assert_eq!(lookup.columns()[0].type_(), &tokio_postgres::types::Type::OID);
    for (oid, name) in
        [(1259_u32, "pg_class"), (1247, "pg_type"), (1249, "pg_attribute"), (2615, "pg_namespace")]
    {
        let row = client.query_one(&lookup, &[&oid]).await?;
        assert_eq!(row.try_get::<_, u32>(0)?, oid);
        assert_eq!(row.try_get::<_, i64>(1)?, i64::from(oid));
        assert_eq!(row.try_get::<_, String>(2)?, name);
        assert_eq!(row.try_get::<_, String>(3)?, "pg_catalog");
    }
    let row = client
        .query_one(
            "SELECT a.atttypid, t.typname FROM pg_attribute a
         JOIN pg_type t ON t.oid=a.atttypid
         WHERE a.attrelid='pg_catalog.pg_class'::regclass AND a.attname='oid'",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, u32>(0)?, 26);
    assert_eq!(row.try_get::<_, String>(1)?, "oid");
    Ok(())
}

/// A negative int4 reinterprets its bits, but bigint must be in uint32 range.
/// Every accepted OID round-trips in a table and on the wire.
#[tokio::test]
async fn invariant_oid_casts_and_keys_use_unsigned_range() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute("CREATE TABLE pointers (id oid PRIMARY KEY)").await?;
    let insert = client.prepare("INSERT INTO pointers VALUES ($1) RETURNING id").await?;
    for id in [u32::MAX, 0, 1] {
        let row = client.query_one(&insert, &[&id]).await?;
        assert_eq!(row.try_get::<_, u32>(0)?, id);
    }
    let row = client
        .query_one("SELECT id, id::int, id::bigint FROM pointers WHERE id = (-1)::integer", &[])
        .await?;
    assert_eq!(row.try_get::<_, u32>(0)?, u32::MAX);
    assert_eq!(row.try_get::<_, i32>(1)?, -1);
    assert_eq!(row.try_get::<_, i64>(2)?, i64::from(u32::MAX));
    for n in [-1_i64, 4_294_967_296] {
        let Err(e) = client.query("SELECT $1::bigint::oid", &[&n]).await else {
            return Err("bigint conversion silently wrapped".into());
        };
        assert_eq!(e.code(), Some(&tokio_postgres::error::SqlState::NUMERIC_VALUE_OUT_OF_RANGE));
    }
    let rows = client.query("SELECT id FROM pointers ORDER BY id", &[]).await?;
    assert_eq!(rows.len(), 3);
    for (row, id) in rows.iter().zip([0_u32, 1, u32::MAX]) {
        assert_eq!(row.try_get::<_, u32>(0)?, id);
    }
    Ok(())
}

/// Catalog rows describe the same physical columns and key order the
/// executor wrote, including type modifiers, defaults and dropped objects.
#[tokio::test]
async fn invariant_catalog_exposes_table_and_index_layout() -> TestResult<()> {
    let client = connect().await?;
    client.batch_execute(
        "CREATE TABLE orders(id BIGINT, Label VARCHAR(26) NOT NULL DEFAULT 'hello', zone INTEGER, PRIMARY KEY (zone,id));
         CREATE INDEX orders_label ON orders(label DESC)"
    ).await?;
    let row = client
        .query_one(
            "SELECT c.tableoid, c.relowner=r.oid, t.oid=c.reltype, t.typrelid=c.oid
        FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner JOIN pg_type t ON t.oid=c.reltype
        WHERE c.relname='orders'",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, u32>(0)?, 1259);
    for i in 1..4 {
        assert!(row.try_get::<_, bool>(i)?);
    }
    let rows=client.query("SELECT a.attname, a.attstorage, a.attalign, a.attlen, a.attnotnull, a.attislocal, a.atthasdef,
        pg_catalog.format_type(t.oid,a.atttypmod)
        FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
        WHERE a.attrelid='orders'::regclass ORDER BY a.attnum",&[]).await?;
    assert_eq!(rows.len(), 3);
    for (row, (name, storage, align, width, default, ty)) in rows.iter().zip([
        ("id", "p", "d", 8, false, "bigint"),
        ("label", "x", "i", -1, true, "character varying(26)"),
        ("zone", "p", "i", 4, false, "integer"),
    ]) {
        assert_eq!(row.try_get::<_, String>(0)?, name);
        assert_eq!(row.try_get::<_, String>(1)?, storage);
        assert_eq!(row.try_get::<_, String>(2)?, align);
        assert_eq!(row.try_get::<_, i16>(3)?, width);
        assert!(row.try_get::<_, bool>(4)?);
        assert!(row.try_get::<_, bool>(5)?);
        assert_eq!(row.try_get::<_, bool>(6)?, default);
        assert_eq!(row.try_get::<_, String>(7)?, ty);
    }
    let keys = client
        .query(
            "SELECT i.indkey,i.indnatts,i.indisready,pg_get_constraintdef(c.oid)
        FROM pg_index i LEFT JOIN pg_constraint c ON c.conindid=i.indexrelid
        WHERE i.indrelid='orders'::regclass ORDER BY i.indisprimary",
            &[],
        )
        .await?;
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0].try_get::<_, String>(0)?, "2");
    assert_eq!(keys[1].try_get::<_, String>(0)?, "3 1");
    assert_eq!(keys[1].try_get::<_, i16>(1)?, 2);
    assert!(keys[1].try_get::<_, bool>(2)?);
    assert_eq!(keys[1].try_get::<_, String>(3)?, "PRIMARY KEY (zone, id)");
    Ok(())
}

/// Defaults, views and stored routines must remain visible through a single
/// transaction's snapshot. No catalog may retain a rolled-back definition.
#[tokio::test]
async fn invariant_catalog_dependencies_follow_transaction_visibility() -> TestResult<()> {
    let client = connect().await?;
    let objects = "SELECT count(*) FROM pg_class WHERE relname IN ('tasks','worklist')";
    let procedures = "SELECT proname,proargtypes,prosrc FROM pg_proc WHERE proname='echo_text'";
    client.batch_execute(
        "BEGIN;
        CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT DEFAULT 'new');
        CREATE VIEW worklist AS SELECT id, title FROM tasks;
        CREATE FUNCTION echo_text(x text) RETURNS text AS $$ BEGIN RETURN x; END $$ LANGUAGE plpgsql"
    ).await?;
    let row = client.query_one(procedures, &[]).await?;
    assert_eq!(row.try_get::<_, String>(0)?, "echo_text");
    assert_eq!(row.try_get::<_, String>(1)?, "25");
    assert!(row.try_get::<_, String>(2)?.contains("RETURN x"));
    let row = client
        .query_one(
            "SELECT d.refobjsubid, a.adbin FROM pg_depend d JOIN pg_attrdef a
         ON a.tableoid=d.classid AND a.oid=d.objid
         WHERE d.refobjid='tasks'::regclass",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, i32>(0)?, 2);
    assert_eq!(row.try_get::<_, String>(1)?, "'new'::text");
    let row = client
        .query_one(
            "SELECT r.rulename, d.deptype FROM pg_rewrite r JOIN pg_depend d
         ON d.classid=r.tableoid AND d.objid=r.oid
         WHERE r.ev_class='worklist'::regclass AND d.refobjid='tasks'::regclass",
            &[],
        )
        .await?;
    assert_eq!(row.try_get::<_, String>(0)?, "_RETURN");
    assert_eq!(row.try_get::<_, String>(1)?, "n");
    assert_eq!(client.query_one(objects, &[]).await?.try_get::<_, i64>(0)?, 2);
    client.batch_execute("ROLLBACK").await?;
    assert_eq!(client.query_one(objects, &[]).await?.try_get::<_, i64>(0)?, 0);
    assert_eq!(client.query(procedures, &[]).await?.len(), 0);
    Ok(())
}

/// The exported state follows reservations, including rolled back allocation.
/// Explicit values never advance an identity counter.
#[tokio::test]
async fn invariant_catalog_exports_live_identity_reservations() -> TestResult<()> {
    let client = connect().await?;
    let sequences = client.prepare("SELECT seqrelid,seqmax FROM pg_sequence").await?;
    assert_eq!(client.query(&sequences, &[]).await?.len(), 0);
    client.batch_execute("CREATE TABLE events (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, label TEXT)").await?;
    let meta = client.query_one(&sequences, &[]).await?;
    assert_eq!(meta.try_get::<_, i64>(1)?, i64::MAX);
    let id = meta.try_get::<_, u32>(0)?;
    let dep = client
        .query_one(
            "SELECT c.relname,d.refobjsubid FROM pg_class c JOIN pg_depend d
        ON d.classid=c.tableoid AND d.objid=c.oid WHERE c.oid=$1 AND c.relkind='S'
        AND d.refobjid='events'::regclass AND d.deptype='i'",
            &[&id],
        )
        .await?;
    assert_eq!(dep.try_get::<_, String>(0)?, "events_id_seq");
    assert_eq!(dep.try_get::<_, i32>(1)?, 1);
    let state = client.prepare("SELECT last_value,is_called FROM public.events_id_seq").await?;
    let first = client.query_one(&state, &[]).await?;
    assert_eq!(first.try_get::<_, i64>(0)?, 1);
    assert!(!first.try_get::<_, bool>(1)?);
    client
        .batch_execute(
            "INSERT INTO events(label) VALUES ('first');
        INSERT INTO events VALUES(150,'manual'); BEGIN;
        INSERT INTO events(label) VALUES ('gap'); ROLLBACK",
        )
        .await?;
    let current = client.query_one(&state, &[]).await?;
    assert_eq!(current.try_get::<_, i64>(0)?, 2);
    assert!(current.try_get::<_, bool>(1)?);
    assert!(client.batch_execute("UPDATE events_id_seq SET last_value=50").await.is_err());
    let row =
        client.query_one("INSERT INTO events(label) VALUES ('second') RETURNING id", &[]).await?;
    assert_eq!(row.try_get::<_, i64>(0)?, 3);
    client.batch_execute("DROP TABLE events").await?;
    assert_eq!(client.query(&sequences, &[]).await?.len(), 0);
    assert!(client.query(&state, &[]).await.is_err());
    Ok(())
}

/// Explicitly empty catalogs still carry a schema. Unknown names are
/// rejected so a new feature cannot disappear behind an empty result.
#[tokio::test]
async fn invariant_catalog_distinguishes_empty_from_unknown() -> TestResult<()> {
    use tokio_postgres::types::Type;
    let client = connect().await?;
    let policies =
        client.prepare("SELECT tableoid, polname, polroles, polpermissive FROM pg_policy").await?;
    let types = policies.columns().iter().map(tokio_postgres::Column::type_).collect::<Vec<_>>();
    assert_eq!(types, [&Type::OID, &Type::TEXT, &Type::OID_ARRAY, &Type::BOOL]);
    assert_eq!(client.query(&policies, &[]).await?.len(), 0);
    let Err(error) = client.prepare("SELECT * FROM pg_missing_catalog").await else {
        return Err("accepted an unrecognized catalog".into());
    };
    assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE));
    Ok(())
}
