# SQL conformance

BasisDB's SQL measured against the SQLite sqllogictest corpus, run on the
in-process session as the `postgresql` engine by `tests/sql/slt.sh`.
A record is refused when BasisDB answers SQLSTATE 0A000, or when it reads a
table that an earlier refusal left uncreated.

- Date: 2026-12-15
- Corpus: gregrahn/sqllogictest at `c93ac416f05635ff5cc490009add936d9753d01d`

| File | Records | Passed | Failed | Refused | Skipped | First failure |
|---|--:|--:|--:|--:|--:|--:|
| evidence/in1.test | 132 | 128 | 4 | 0 | 84 | 279 |
| evidence/in2.test | 53 | 45 | 8 | 0 | 1 | 81 |
| evidence/slt_lang_aggfunc.test | 5 | 5 | 0 | 0 | 0 | - |
| evidence/slt_lang_createtrigger.test | 26 | 5 | 0 | 21 | 0 | - |
| evidence/slt_lang_createview.test | 15 | 15 | 0 | 0 | 10 | - |
| evidence/slt_lang_dropindex.test | 8 | 8 | 0 | 0 | 0 | - |
| evidence/slt_lang_droptable.test | 12 | 12 | 0 | 0 | 0 | - |
| evidence/slt_lang_droptrigger.test | 12 | 6 | 0 | 6 | 0 | - |
| evidence/slt_lang_dropview.test | 13 | 13 | 0 | 0 | 0 | - |
| evidence/slt_lang_reindex.test | 7 | 6 | 1 | 0 | 0 | 37 |
| evidence/slt_lang_replace.test | 14 | 6 | 6 | 2 | 0 | 42 |
| evidence/slt_lang_update.test | 27 | 24 | 3 | 0 | 0 | 88 |
| index/between/1/slt_good_0.test | 10022 | 10022 | 0 | 0 | 0 | - |
| select1.test | 1031 | 1031 | 0 | 0 | 0 | - |
| select2.test | 1031 | 1031 | 0 | 0 | 0 | - |
| select3.test | 3351 | 3351 | 0 | 0 | 0 | - |
| select4.test | 3857 | 3857 | 0 | 0 | 0 | - |
| select5.test | 1436 | 1436 | 0 | 0 | 0 | - |
| **Total** | 21052 | 21001 | 22 | 29 | 95 |  |

Passed 21001 of 21052 records run (99.7%), refused 29 (0.1%).

| Refusal | Records |
|---|--:|
| BasisDB does not support this statement. | 27 |
| BasisDB does not support INSERT OR. | 2 |
