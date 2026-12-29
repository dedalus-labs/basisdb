//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Recursive evaluation consumes only the previous iteration's rows, and
//! UNION must identify repetitions by SQL equality, including NULL.
use basisdb_mvcc::Value::{self, Bool, Int, Null, Str};
use basisdb_sql::kv::Memory;
use basisdb_sql::session::{Output, execute};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn rows(sql: &str) -> Result<Vec<Vec<Value>>> {
    let db = Memory::new();
    let statements = basisdb_sql::parse(sql)?;
    let Output::Rows { rows, .. } = execute(&db, &statements[0]).await? else {
        return Err("expected rows".into());
    };
    Ok(rows)
}

#[tokio::test]
async fn recursive_union_terminates_on_a_cycle() -> Result<()> {
    let sql = "WITH RECURSIVE reachable(node) AS (
        VALUES(1),(1)
        UNION SELECT e.dest FROM reachable r JOIN (VALUES(1,2),(2,3),(3,1),(2,4)) e(src,dest)
        ON e.src=r.node)
        SELECT node FROM reachable ORDER BY node";
    assert_eq!(rows(sql).await?, vec![vec![Int(1)], vec![Int(2)], vec![Int(3)], vec![Int(4)]]);
    let sql = "WITH RECURSIVE seen(n) AS (SELECT NULL::integer UNION SELECT n FROM seen) SELECT * FROM seen";
    assert_eq!(rows(sql).await?, vec![vec![Null]]);
    Ok(())
}

#[tokio::test]
async fn recursive_all_preserves_duplicate_paths() -> Result<()> {
    let sql = "WITH RECURSIVE level(n) AS (
         VALUES(1),(1) UNION ALL SELECT n+1 FROM level WHERE n<4)
         SELECT n,count(*) FROM level GROUP BY n ORDER BY n";
    let expected: Vec<_> = (1..=4).map(|n| vec![Int(n), Int(2)]).collect();
    assert_eq!(rows(sql).await?, expected);
    Ok(())
}

#[tokio::test]
async fn catalog_arrays_are_typed_relations() -> Result<()> {
    let sql = "SELECT t.id FROM unnest('{52,11,NULL,11}'::pg_catalog.oid[]) AS t(id) ORDER BY 1";
    assert_eq!(rows(sql).await?, vec![vec![Int(11)], vec![Int(11)], vec![Int(52)], vec![Null]]);
    let sql = "SELECT option_name,option_value FROM pg_catalog.pg_options_to_table(ARRAY['a=b=c','x=y']) ORDER BY 1";
    assert_eq!(
        rows(sql).await?,
        vec![vec![Str("a".into()), Str("b=c".into())], vec![Str("x".into()), Str("y".into())]]
    );
    let sql = "SELECT 5 OPERATOR(pg_catalog.=) ANY (ARRAY[3,5]), NULL IS NOT DISTINCT FROM NULL, 1 IS DISTINCT FROM 1.00";
    assert_eq!(rows(sql).await?, vec![vec![Bool(true), Bool(true), Bool(false)]]);
    Ok(())
}
