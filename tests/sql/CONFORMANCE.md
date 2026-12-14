# SQL conformance

BasisDB's SQL measured against the SQLite sqllogictest corpus, run on the
in-process session as the `postgresql` engine by `tests/sql/slt.sh`.
A record is refused when BasisDB answers SQLSTATE 0A000, or when it reads a
table that an earlier refusal left uncreated.

- Date: 2026-12-13
- Corpus: gregrahn/sqllogictest at `c93ac416f05635ff5cc490009add936d9753d01d`

| File | Records | Passed | Failed | Refused | Skipped | First failure |
|---|--:|--:|--:|--:|--:|--:|
| evidence/in1.test | 132 | 36 | 0 | 96 | 84 | - |
| evidence/in2.test | 53 | 28 | 8 | 17 | 1 | 81 |
| evidence/slt_lang_aggfunc.test | 5 | 5 | 0 | 0 | 0 | - |
| evidence/slt_lang_createtrigger.test | 26 | 5 | 0 | 21 | 0 | - |
| evidence/slt_lang_createview.test | 15 | 6 | 0 | 9 | 10 | - |
| evidence/slt_lang_dropindex.test | 8 | 8 | 0 | 0 | 0 | - |
| evidence/slt_lang_droptable.test | 12 | 10 | 0 | 2 | 0 | - |
| evidence/slt_lang_droptrigger.test | 12 | 6 | 0 | 6 | 0 | - |
| evidence/slt_lang_dropview.test | 13 | 6 | 0 | 7 | 0 | - |
| evidence/slt_lang_reindex.test | 7 | 6 | 1 | 0 | 0 | 37 |
| evidence/slt_lang_replace.test | 14 | 6 | 6 | 2 | 0 | 42 |
| evidence/slt_lang_update.test | 27 | 24 | 3 | 0 | 0 | 88 |
| index/between/1/slt_good_0.test | 10022 | 0 | 20 | 10002 | 0 | 23219 |
| select1.test | 1031 | 414 | 0 | 617 | 0 | - |
| select2.test | 1031 | 363 | 0 | 668 | 0 | - |
| select3.test | 3351 | 1321 | 0 | 2030 | 0 | - |
| select4.test | 3857 | 1042 | 0 | 2815 | 0 | - |
| select5.test | 1436 | 704 | 0 | 732 | 0 | - |
| **Total** | 21052 | 3990 | 38 | 17024 | 95 |  |

Passed 3990 of 21052 records run (18.9%), refused 17024 (80.8%).

| Refusal | Records |
|---|--:|
| Its table was not created, because an earlier statement was refused. | 10012 |
| BasisDB does not support joins. | 2546 |
| BasisDB does not support set operations, VALUES or nested queries. | 1000 |
| BasisDB does not support the expression EXISTS (SELECT 1 FROM t1 AS x WHERE x.b < t1.b). | 706 |
| BasisDB does not support the expression (SELECT count(*) FROM t1 AS x WHERE x.b < t1.b). | 656 |
| BasisDB does not support the expression CASE a + 1 WHEN b THEN 111 WHEN c THEN 222 WHEN d THEN 333 WHEN e THEN 444 ELSE 555 END. | 656 |
| BasisDB does not support the expression (SELECT count(*) FROM t1 AS x WHERE x.c > t1.c AND x.d < t1.d). | 604 |
| BasisDB does not support the expression (SELECT avg(c) FROM t1). | 590 |
| BasisDB does not support the function call coalesce(a, b, c, d, e). | 103 |
| BasisDB does not support this statement. | 31 |
