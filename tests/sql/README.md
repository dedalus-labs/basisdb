# PostgreSQL qualification

Run the suite from the BasisDB root on an unprivileged host with the pinned
Rust toolchain, protoc, Python 3.11+, curl, tar, shasum and PostgreSQL 19.0
including pg_regress.

```sh
python3 tests/sql/qualify.py /tmp/bdb-results
```

Choose a new output directory. The runner builds the node and SQL checker.
It provisions temporary, password-protected databases on loopback and removes
them at exit. It verifies the upstream source archives by SHA-256. To reuse a
local copy set `PG_SOURCE_ARCHIVE` to the PostgreSQL 19.0 tar.bz2 file and
`SLT_CACHE` to the directory containing the pinned sqllogictest tar.gz.

## Pass criteria

Require exit zero and every entry in `results.json` true on the same build.
A missing report means the run is incomplete. Do not average scores or
exclude a missing dependency. Inspect the logs and regression diffs beside
the JSON. Every check has a different purpose.

* **Rust and physical plans.** Compare the optimized and full-scan results
  for the same logical query. With 256, 2,048 and 16,384 rows a
  point or reverse lookup must inspect one candidate, a prefix four, and a
  two-row IN two. A plan can be correct and still exceed this budget.
  Check NULL partitions, partial index eligibility, uniqueness, hidden keys,
  transaction overlays, rollbacks and stale read conflicts. The
  [planner tests](../../basisdb-sql/tests/planner.rs) also check hidden sort
  keys, early stopping, outer joins and dependent inputs. A skewed join
  must preserve the output at every budget from 0 through 32.
* **Generated streams.** Run seeds 1 through 200, 60 steps each, for the
  common subset against PostgreSQL and SQLite and the strict profile against
  PostgreSQL. A seed passes only when every expected step completes and
  results agree. The nine mandatory errors in each strict stream require
  their exact SQLSTATE. Observe state after each rejected write. The
  profile also compares full and three-way joins, correlated counts,
  NULL membership, EXCEPT ALL, mixed-direction indexes and decimal means.
* **SQL breadth.** All records of select1 through select5 in the pinned
  [sqllogictest corpus][slt]
  must pass. Empty inputs, refusals and skips fail. The broader diagnostic
  report also includes SQLite-specific scripts. It is not the release gate.
* **Upstream behavior.** Run the unchanged boolean, uuid, date, time,
  timetz, timestamp, timestamptz, bit, interval, int2, int4, int8 and varchar
  scripts with [pg_regress][regress]. Both servers load the four
  required CREATE and INSERT blocks from the pinned upstream
  `test_setup.sql`. The same 13 files must pass on a fresh PostgreSQL
  instance to control for locale, installation and fixture problems.
* **Client protocols.** Execute a parameterized statement twice through
  pgbench prepared mode and verify its value. Dump a table through pg_dump,
  restore it into a fresh PostgreSQL database, and check its row. Also
  restore a whole custom-format archive with `pg_restore`. Check the
  composite primary key, unique index, empty table types, Unicode, NULL,
  quotes and backslashes. Check the complete key range and every value
  of an 8,193-row indexed insert. Verify that a dependent view resolves with an
  empty search path, a UNIQUE constraint remains a constraint, and the
  next generated identity respects a rolled-back reservation. Both formats
  omit owners and ACLs. Run the same checks against PostgreSQL first.

## Full corpus

Run all 622 files from the same verified archive, including SQLite-specific
cases. The report goes to standard output. Each file gets a fresh database.
Files run in parallel and results appear in path order.

```sh
bash tests/sql/slt.sh --all > /tmp/bdb-corpus.md
```

This is a diagnostic. The report separates failures, refused operations and
engine-specific skips. For instance, PostgreSQL rejects unary plus on text
and protects views with dependents. SQLite accepts both the unary operator
and a parent view drop. Preserve those differences when assessing the
PostgreSQL dialect. The original five-file strict check remains mandatory.

## Crash recovery

From the repository root with Python 3.11+, the pinned Rust toolchain,
protoc and `psql`, run

```sh
python3 -B tests/sql/recovery.py
```

The test covers WAL replay, local disk checkpoints, memory with full
images, and a shared checkpoint directory. It checks that live files stay
on the local volume, kills each process after an acknowledged commit and
reopens the original data directory. The new process must see
the committed rows, keep a delete and a rollback, and enforce both unique
indexes. The last transaction mixes small edits with a 12,345-row insert.
The node tests also verify that a pinned reader sees the old state, a
replacement leader sees all 50,000 row and index keys at one revision,
and a late conflict or oversized batch leaves no prefix.

This exercises process death on stable storage. It does not cover
loss or rollback of the disk.

## Check the formal model

With Lean 4.31.0 and Lake on your path, run this additional check from
the repository root.

```sh
python3 -B tests/sql/plans.py
```

The runner builds the local node and the [Lean model](../../spec/23-plan-semantics.md).
It creates two disposable servers with the same isolation as qualification.
Each server must match 1,352 counts across 169 pairs of short nullable lists.
The comparisons test finite examples. The Lean theorems cover the model.

## Reproduction

```sh
cargo test --locked -p basisdb-sql --lib ir_cost -- --nocapture
bash tests/sql/slt.sh --strict
```

For a failed stream, use the seed from its JSON line, the same profile and
a fresh prefix. The checker creates tables. Use **disposable** servers only.
Set `BDB_TEST_URL` and `BDB_TEST_ORACLE` in a temporary shell to the BasisDB
and PostgreSQL connection URLs. For SQLite set `BDB_TEST_ORACLE` to `sqlite`
and choose the shared profile. Explicit flags take precedence. Close that
shell after replay so later checks do not reuse those connections.

```sh
cargo run --locked --bin bdb-sqlcheck -- diff --profile postgres --seed 1 --prefix replay1
```

## Limits

The suite is a necessary gate for the tested contract. Before accepting a
production workload, also require the full workspace suite, its real client
and migration corpus, named throughput and tail-latency budgets, recovery
from backup, and failure testing across independent zones. The selected
upstream scripts cover only part of PostgreSQL. Add a reproducer for each
new divergence. Keep the [proof scope](../../spec/16-sql.md#proof-boundaries)
separate from workload results.

[slt]: https://github.com/gregrahn/sqllogictest/tree/c93ac416f05635ff5cc490009add936d9753d01d
[regress]: https://www.postgresql.org/docs/19/regress-run.html
