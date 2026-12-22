//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Observable results across scopes, join boundaries and bag operations.
#![allow(clippy::expect_used, clippy::panic)]
use basisdb_mvcc::Value::{self, Bool, Int, Null};
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::ServeError;
use basisdb_sql::session::{Output, execute};

async fn run(db: &Memory, sql: &str) -> Result<Output, ServeError> {
    let statements = basisdb_sql::parse(sql).expect("parse");
    assert_eq!(statements.len(), 1);
    execute(db, &statements[0]).await
}

async fn rows(db: &Memory, sql: &str) -> Vec<Vec<Value>> {
    let Output::Rows { columns, rows } = run(db, sql).await.expect(sql) else {
        panic!("expected rows for {sql}")
    };
    assert!(rows.iter().all(|r| r.len() == columns.len()));
    rows
}

async fn setup() -> Memory {
    let db = Memory::new();
    for sql in [
        "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER)",
        "CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER)",
        "INSERT INTO a VALUES (1,10),(2,10),(3,30),(4,NULL)",
        "INSERT INTO b VALUES (5,10),(6,10),(7,70),(8,NULL)",
    ] {
        run(&db, sql).await.expect(sql);
    }
    db
}

#[tokio::test]
async fn preserve_unmatched_occurrences_before_filtering() {
    let db = setup().await;
    assert_eq!(
        rows(&db, "SELECT a.id, b.id FROM a FULL JOIN b ON a.k=b.k ORDER BY 1,2").await,
        vec![
            vec![Int(1), Int(5)],
            vec![Int(1), Int(6)],
            vec![Int(2), Int(5)],
            vec![Int(2), Int(6)],
            vec![Int(3), Null],
            vec![Int(4), Null],
            vec![Null, Int(7)],
            vec![Null, Int(8)]
        ]
    );
    assert_eq!(
        rows(&db, "SELECT count(*) FROM a LEFT JOIN b ON a.k=b.k AND b.id>6").await,
        vec![vec![Int(4)]]
    );
    assert_eq!(
        rows(&db, "SELECT count(*) FROM a LEFT JOIN b ON a.k=b.k WHERE b.id>6").await,
        vec![vec![Int(0)]]
    );
}

#[tokio::test]
async fn distinguish_occurrences_of_the_same_table() {
    let db = setup().await;
    assert_eq!(
        rows(&db, "SELECT x.*, y.id FROM a x, a y WHERE x.k=y.k AND x.id<y.id").await,
        vec![vec![Int(1), Int(10), Int(2)]]
    );
    assert_eq!(
        run(&db, "SELECT id FROM a x JOIN a y ON x.k=y.k").await.expect_err("ambiguous").sqlstate(),
        "42702"
    );
    assert_eq!(
        run(&db, "SELECT x.id FROM a x, b x").await.expect_err("duplicate alias").sqlstate(),
        "42712"
    );
    assert_eq!(
        rows(
            &db,
            "SELECT x.id, count(y.id) FROM a x LEFT JOIN b y ON y.k=x.k GROUP BY x.id ORDER BY x.id"
        )
        .await,
        vec![
            vec![Int(1), Int(2)],
            vec![Int(2), Int(2)],
            vec![Int(3), Int(0)],
            vec![Int(4), Int(0)]
        ]
    );
}

#[tokio::test]
async fn preserve_bag_counts_in_set_operations() {
    let db = setup().await;
    assert_eq!(
        rows(&db, "SELECT k FROM a INTERSECT ALL SELECT k FROM b ORDER BY k").await,
        vec![vec![Int(10)], vec![Int(10)], vec![Null]]
    );
    assert_eq!(rows(&db, "SELECT k FROM a EXCEPT SELECT k FROM b").await, vec![vec![Int(30)]]);
    assert_eq!(
        rows(&db, "(VALUES (1),(1),(2)) EXCEPT ALL (VALUES (1)) ORDER BY 1 DESC").await,
        vec![vec![Int(2)], vec![Int(1)]]
    );
    assert_eq!(
        rows(&db, "SELECT 1 UNION SELECT 1 UNION ALL SELECT 3 ORDER BY 1 DESC LIMIT 1").await,
        vec![vec![Int(3)]]
    );
}

#[tokio::test]
async fn bind_inner_programs_at_their_outer_row() {
    let db = setup().await;
    assert_eq!(rows(&db,"SELECT x.id,(SELECT count(*) FROM b WHERE b.k=x.k) FROM a x WHERE EXISTS (SELECT 1 FROM b y WHERE y.k=x.k) ORDER BY 1").await,vec![vec![Int(1),Int(2)],vec![Int(2),Int(2)]]);
    assert_eq!(
        rows(&db, "SELECT k NOT IN (SELECT k FROM b) FROM a ORDER BY id").await,
        vec![vec![Bool(false)], vec![Bool(false)], vec![Null], vec![Null]]
    );
    assert_eq!(
        rows(&db, "SELECT NULL NOT IN (SELECT id FROM b WHERE id=0)").await,
        vec![vec![Bool(true)]]
    );
    assert_eq!(
        run(&db, "SELECT (SELECT id FROM b)").await.expect_err("cardinality").sqlstate(),
        "21000"
    );
}

#[tokio::test]
async fn evaluate_only_selected_branches() {
    let db = setup().await;
    assert_eq!(rows(&db,"SELECT CASE k WHEN 10 THEN id WHEN NULL THEN 0 ELSE -1 END, coalesce(NULL,k,id,1/0) FROM a ORDER BY id").await,
    vec![vec![Int(1),Int(10)],vec![Int(2),Int(10)],vec![Int(-1),Int(30)],vec![Int(-1),Int(4)]]);
    assert_eq!(rows(&db, "SELECT EXISTS(SELECT 1/0 FROM a)").await, vec![vec![Bool(true)]]);
}

#[tokio::test]
async fn preserve_decimal_means_across_subqueries() {
    let db = Memory::new();
    run(&db, "CREATE TABLE samples (v bigint)").await.expect("create");
    run(&db, "INSERT INTO samples VALUES (9007199254740992),(9007199254740993),(NULL)")
        .await
        .expect("insert");
    assert_eq!(
        rows(&db, "SELECT avg(v) FROM samples").await,
        vec![vec![Value::Str("9007199254740992.5000".into())]]
    );
    assert_eq!(
        rows(&db, "SELECT v FROM samples WHERE v > (SELECT avg(v) FROM samples)").await,
        vec![vec![Int(9_007_199_254_740_993)]]
    );
    assert_eq!(rows(&db, "SELECT avg(v) FROM samples WHERE v IS NULL").await, vec![vec![Null]]);
}

#[tokio::test]
async fn seek_across_mixed_directions() {
    let db = Memory::new();
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT, n INTEGER)",
        "INSERT INTO t VALUES (1,'ab',2),(2,'a',30),(3,'a',3),(4,NULL,20),(5,'b',8)",
        "CREATE INDEX reverse ON t (v DESC, n ASC, id DESC)",
    ] {
        run(&db, sql).await.expect(sql);
    }
    assert_eq!(
        rows(&db, "SELECT id FROM t WHERE v>='a' AND v<'b' ORDER BY id").await,
        vec![vec![Int(1)], vec![Int(2)], vec![Int(3)]]
    );
    assert_eq!(rows(&db, "SELECT id FROM t WHERE v='a' AND n>3").await, vec![vec![Int(2)]]);
    assert_eq!(rows(&db, "SELECT id FROM t WHERE v IS NULL").await, vec![vec![Int(4)]]);
    run(&db, "UPDATE t SET v='aaa' WHERE id=2").await.expect("update");
    assert_eq!(rows(&db, "SELECT id FROM t WHERE v='a' ORDER BY id").await, vec![vec![Int(3)]]);
}

/// Every stopping point must preserve ties, null placement and hidden sort keys.
#[tokio::test]
async fn keep_order_at_any_budget() {
    use basisdb_sql::{Planner, session::execute_with};
    let db = setup().await;
    let sql = "SELECT x.id,y.id FROM a x CROSS JOIN b y ORDER BY x.k NULLS FIRST, y.k DESC NULLS LAST LIMIT 3 OFFSET 1";
    let parsed = basisdb_sql::parse(sql).expect("parse");
    let mut initial = None;
    for budget in [0, 1, 2, 3, 8, 128] {
        let mut planner = Planner::new(budget);
        let output = execute_with(&db, &parsed[0], &mut planner).await.expect(sql);
        assert_eq!(initial.get_or_insert_with(|| output.clone()), &output);
        assert!(planner.explored() <= budget);
    }
    assert_eq!(
        rows(&db, sql).await,
        vec![vec![Int(4), Int(5)], vec![Int(4), Int(6)], vec![Int(4), Int(8)]]
    );
}

#[tokio::test]
async fn order_numeric_results_by_value() {
    let db = Memory::new();
    run(&db, "CREATE TABLE d (id INTEGER, v INTEGER)").await.expect("create");
    run(&db, "INSERT INTO d VALUES (1,20),(1,20),(2,3),(2,4),(3,NULL)").await.expect("insert");
    assert_eq!(
        rows(&db, "SELECT id FROM d GROUP BY id ORDER BY avg(v) NULLS LAST").await,
        vec![vec![Int(2)], vec![Int(1)], vec![Int(3)]]
    );
}

/// A dependent input runs under each outer occurrence, including those
/// for which the right side produces no qualifying row.
#[tokio::test]
async fn preserve_lateral_scope_across_outer_joins() {
    let db = setup().await;
    assert_eq!(rows(&db,"SELECT x.id,y.k FROM a x LEFT JOIN LATERAL (SELECT id AS k FROM b WHERE k=x.k ORDER BY id DESC LIMIT 1) y ON true ORDER BY 1").await,
        vec![vec![Int(1),Int(6)],vec![Int(2),Int(6)],vec![Int(3),Null],vec![Int(4),Null]]);
    assert_eq!(rows(&db,"SELECT x.i, y.j FROM (VALUES (1),(2),(2)) AS x(i) CROSS JOIN LATERAL (SELECT x.i+1 AS j) y ORDER BY 1").await,
        vec![vec![Int(1),Int(2)],vec![Int(2),Int(3)],vec![Int(2),Int(3)]]);
    assert!(run(&db, "SELECT x.id FROM a x CROSS JOIN (SELECT x.id) t").await.is_err());
    assert_eq!(
        rows(&db, "SELECT x.id, (VALUES (x.id+1)) FROM a x ORDER BY 1 LIMIT 1").await,
        vec![vec![Int(1), Int(2)]]
    );
}

/// A small input can lead to a large fan-out. Starting with the two
/// selective keys should avoid probing every row under the hot key.
#[tokio::test]
async fn reduce_probe_work_without_changing_output_slots() {
    use basisdb_sql::{Planner, session::execute_with};
    let db = Memory::new();
    for name in ["owners", "links", "allowed"] {
        run(&db, &format!("CREATE TABLE {name} (id INTEGER PRIMARY KEY, k INTEGER)"))
            .await
            .expect(name);
    }
    run(&db, "INSERT INTO owners VALUES (1,42)").await.expect("owner");
    run(&db, "INSERT INTO allowed VALUES (2,5),(8,7)").await.expect("allowed");
    let fanout = (0..100).map(|i| format!("({i},42)")).collect::<Vec<_>>().join(",");
    run(&db, &format!("INSERT INTO links VALUES {fanout}")).await.expect("links");
    let sql =
        "SELECT a.id,b.id,c.k FROM owners a JOIN links b ON a.k=b.k JOIN allowed c ON c.id=b.id";
    let parsed = basisdb_sql::parse(sql).expect("parse");
    let mut visits = Vec::new();
    for budget in 0..=32 {
        let mut planner = Planner::new(budget);
        let output = execute_with(&db, &parsed[0], &mut planner).await.expect(sql);
        let Output::Rows { rows, .. } = output else { panic!("expected rows") };
        assert_eq!(rows, vec![vec![Int(1), Int(2), Int(5)], vec![Int(1), Int(8), Int(7)]]);
        assert!(planner.explored() <= budget);
        visits.push(planner.visits());
    }
    assert_eq!(visits[0], 103);
    // Owners × allowed costs one plus two visits. Each bound id probes one link.
    assert_eq!(visits[32], 5);
}

#[tokio::test]
async fn preserve_tie_order_when_selecting_only_a_prefix() {
    use basisdb_sql::{Planner, session::execute_with};
    let sql = "SELECT id FROM (VALUES (3,0),(4,NULL),(2,0),(7,0),(1,NULL),(9,4),(6,3),(8,0),(5,0),(0,2)) AS t(id,k) ORDER BY k NULLS FIRST OFFSET 1 LIMIT 1";
    let db = Memory::new();
    let parsed = basisdb_sql::parse(sql).expect("parse");
    let mut full = Planner::new(0);
    let mut partial = Planner::new(1);
    let expected = execute_with(&db, &parsed[0], &mut full).await.expect(sql);
    let actual = execute_with(&db, &parsed[0], &mut partial).await.expect(sql);
    assert_eq!(actual, expected);
    assert_eq!(rows(&db, sql).await, vec![vec![Int(1)]]);
    assert_eq!(partial.explored(), 1);
}

/// Decimal display scale cannot affect identity, order, or hash-join eligibility.
#[tokio::test]
async fn compare_numeric_values_across_operator_boundaries() {
    let db = Memory::new();
    for stmt in [
        "CREATE TABLE samples (id INTEGER,v INTEGER)",
        "INSERT INTO samples VALUES (1,3),(1,4),(2,20)",
    ] {
        run(&db, stmt).await.expect(stmt);
    }
    assert_eq!(
        rows(&db, "SELECT min(x.n),max(x.n) FROM (SELECT avg(v) AS n FROM samples GROUP BY id) x")
            .await,
        vec![vec![
            Value::Str("3.5000000000000000".into()),
            Value::Str("20.0000000000000000".into())
        ]]
    );
    assert_eq!(rows(&db,"SELECT x.n FROM (SELECT avg(v) AS n FROM samples GROUP BY id) x JOIN samples y ON x.n=y.v").await,
        vec![vec![Value::Str("20.0000000000000000".into())]]);
}

/// The number of relation occurrences is independent of machine word width.
#[tokio::test]
async fn cover_more_than_one_word_of_aliases() {
    let db = Memory::new();
    run(&db, "CREATE TABLE single (id INTEGER PRIMARY KEY)").await.expect("create");
    run(&db, "INSERT INTO single VALUES (1)").await.expect("insert");
    let names = (0..65).map(|i| format!("single t{i}")).collect::<Vec<_>>().join(",");
    assert_eq!(
        rows(&db, &format!("SELECT t0.id,t64.id FROM {names}")).await,
        vec![vec![Int(1), Int(1)]]
    );
}

/// An untyped string literal takes the subquery column's integer type
/// before execution, even when the subquery is empty.
#[tokio::test]
async fn resolve_membership_literals_before_reading_rows() {
    let db = setup().await;
    for (key, code) in [("'hello'", "22P02"), ("'2147483648'", "22003")] {
        let sql = format!("SELECT {key} NOT IN (SELECT k FROM b WHERE id=0)");
        assert_eq!(run(&db, &sql).await.expect_err("invalid integer").sqlstate(), code);
    }
    assert_eq!(rows(&db, "SELECT '10' IN (SELECT k FROM b)").await, vec![vec![Bool(true)]]);
}
