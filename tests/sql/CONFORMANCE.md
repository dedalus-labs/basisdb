# SQL conformance

BasisDB's SQL measured against the SQLite sqllogictest corpus, run on the
in-process session as the `postgresql` engine by `tests/sql/slt.sh`.
A record is refused when BasisDB answers SQLSTATE 0A000, or when it reads a
table that an earlier refusal left uncreated.

- Date: 2026-12-14
- Corpus: gregrahn/sqllogictest at `c93ac416f05635ff5cc490009add936d9753d01d`

| File | Records | Passed | Failed | Refused | Skipped | First failure |
|---|--:|--:|--:|--:|--:|--:|
| evidence/in1.test | 132 | 54 | 26 | 52 | 84 | 279 |
| evidence/in2.test | 53 | 33 | 8 | 12 | 1 | 81 |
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
| select1.test | 1031 | 1031 | 0 | 0 | 0 | - |
| select2.test | 1031 | 1031 | 0 | 0 | 0 | - |
| select3.test | 3351 | 3351 | 0 | 0 | 0 | - |
| select4.test | 3857 | 3857 | 0 | 0 | 0 | - |
| select5.test | 1436 | 1436 | 0 | 0 | 0 | - |
| **Total** | 21052 | 10875 | 64 | 10113 | 95 |  |

Passed 10875 of 21052 records run (51.6%), refused 10113 (48.0%).

| Refusal | Records |
|---|--:|
| Its table was not created, because an earlier statement was refused. | 10040 |
| BasisDB does not support this statement. | 31 |
| BasisDB does not support the number 1.0. | 12 |
| BasisDB does not support INSERT from anything but VALUES. | 5 |
| BasisDB does not support the column option UNIQUE. | 5 |
| BasisDB does not support the column type FLOAT. | 5 |
| BasisDB does not support the statement DROP VIEW view1. | 4 |
| BasisDB does not support INSERT OR. | 2 |
| BasisDB does not support the literal X'303132'. | 2 |
| BasisDB does not support the number 1.23. | 2 |
