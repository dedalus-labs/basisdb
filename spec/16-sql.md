# SQL

BasisDB's SQL dialect speaks PostgreSQL: its types, its `NULL` logic, its
error codes and its wire protocol. The bar is replacing Postgres under real
production applications
([12-implementation-roadmap.md](12-implementation-roadmap.md)). A set of
reference applications, with their captured queries, migrations and data,
makes that bar testable. SQL is one
dialect over the core model and its catalog
([07-sql-kv-unification.md](07-sql-kv-unification.md)): it decides what a
statement means and what its rows look like, never how they are stored.

This spec grows with the dialect. A statement or constraint is implemented
only after its row in [Statements](#statements) gives its compares, writes
and errors.

## Conformance

Three checks define "replaces Postgres", in this order of authority:

1. **Reference workloads.** Every statement the reference applications run,
   captured from the Postgres databases they use today, returns the same rows
   and errors on BasisDB as on Postgres. The captured corpus orders the work below.
2. **Postgres on random data.** The generator from `basisdb-sqltest` runs each
   supported construct on BasisDB and on Postgres, in the `C` collation, and
   stops at the first difference.
3. **The sqllogictest corpus.** The `select1` to `select5` files pass, as
   `tests/sql/CONFORMANCE.md` records.

A construct outside the supported set returns SQLSTATE `0A000`. It never
approximates.

The [qualification suite](../tests/sql/README.md) runs the database checks.
Replay application workloads separately against the same build.
A missing tool, an incomplete stream or a refused required query blocks a
PostgreSQL compatibility release. The levels below describe targets. A
passing subset qualifies only the workload it exercises.

### Proof boundaries

The inductive invariant in [SqlKeys.lean](lean/SqlKeys.lean) relates membership
in a table with a composite text key to lookup by encoded bytes. It holds for
the empty table. Encoding preserves key equality in both directions, so each
committed insert or delete preserves membership. Induction covers every
finite sequence of these edits. The prefix theorem additionally shows that
a byte prefix formed from whole text components matches exactly the logical
column prefix. Run `lean spec/lean/SqlKeys.lean` with Lean 4.31.0.

[The Anneal fixture](anneal/verify.py) extracts the MVCC watermark check from
the Rust source. On a host with Anneal 0.2.0-alpha.18, run
`python3 spec/anneal/verify.py /tmp/basis-watermark` with a fresh output path.
The proof checks the returned value for every pair of 64-bit revisions.
The fixture omits derives and error display attributes.

The [width proof](anneal/width/README.md) uses the entire signed comparison
module. It proves the inclusive range predicate for all signed 64-bit triples.
It does not prove the caller chose the right SQL type. Regression tests cover
the binder, conversion errors, arithmetic and persisted values. Existing
descriptors recorded as BIGINT keep that width. The original declared width
cannot be recovered from those descriptors.

To compose these results, each layer must establish the next layer’s
assumptions. Open obligations include the Rust key encoder matching the Lean
encoding, SQL plans selecting exactly the rows allowed by three-valued logic,
and transactions publishing their validated edits atomically. Replication
and recovery must apply the same committed prefix exactly once. The
watermark check alone establishes none of these obligations.

## Levels

SQL grows in levels, and each level's exit needs only that level and the ones
before it.

| Level | Adds | Exit |
|---|---|---|
| 1. Tables | Every type in [Types](#types) but serials and enums, composite and absent primary keys, in the `public` schema | The reference applications' `CREATE TABLE` statements, without constraints, run and accept their rows |
| 2. Queries | Joins, subqueries, `UNION`, non-recursive CTEs, aggregates, `DISTINCT`, `HAVING`, `SELECT` without `FROM` | sqllogictest `select1` to `select5` pass |
| 3. Schema | Secondary indexes, `UNIQUE`, defaults, sequences, serials and identity, `CHECK`, foreign keys, `ALTER TABLE`, `TRUNCATE`, enums, schemas and `search_path` | The reference applications' migration DDL applies over the simple protocol |
| 4. Sessions | The extended protocol, transactions, `SET`, `SHOW` and `DISCARD`, `COPY`, `RETURNING`, `ON CONFLICT`, the catalogs ORMs read, the intent protocol for large transactions | The reference applications and their migration tools run against BasisDB unchanged, and a `pg_dump` of their data loads |
| 5. Corpus | Whatever else the captured corpus uses, such as recursive CTEs, `INTERSECT`, `EXCEPT`, windows, `LATERAL` and advisory locks, which first need a session lease in [08-transactions.md](08-transactions.md) | The captured corpus passes in full |

## Types

The table below describes the target core representation. The SQL row
codec currently stores dates as days from 2000-01-01 and preserves
infinities. Timestamps use Unix microseconds with a reserved encoding
for the final part of the PostgreSQL range. The [epoch codec](../basisdb-sql/src/temporal/epoch.rs)
owns comparison, range splitting and wire conversion. An interval uses
the PostgreSQL 16-byte tuple of microseconds, days and months. An index
compares its 30-day-month projection and retains the original fields for
an index-only read. Thus equal spans can still have different calendar
effects.

| SQL type | Core value | Catalog type |
|---|---|---|
| `BIGINT`, `INTEGER`, `SMALLINT`, `SERIAL`, `BIGSERIAL` | `Int`, range checked for the narrower types | `int` |
| `NUMERIC`, `NUMERIC(p, s)` | `Decimal`, rounded to scale `s`, then precision checked | `decimal` |
| `DOUBLE PRECISION` | `Float` | `float` |
| `REAL` | `Float`, rounded to 32 bits and range checked at write | `float` |
| `TEXT`, `VARCHAR`, `VARCHAR(n)`, enums | `Str`, `n` counted in characters, enum labels checked at write | `text` |
| `BOOLEAN` | `Bool` | `bool` |
| `BYTEA` | `Bytes` | `bytes` |
| `UUID` | `Bytes`, 16 bytes, printed as 36 lowercase characters | `uuid` |
| `TIMESTAMPTZ`, `TIMESTAMP` | `Int`, microseconds since the Unix epoch | `timestamp` |
| `DATE` | `Int`, days since the Unix epoch | `date` |
| `TIME` | `Int`, microseconds since midnight | `time` |
| `INTERVAL` | `Map` of `months`, `days` and `micros` | `interval` |
| `JSONB` | `Null`, `Bool`, `Int`, `Decimal`, `Str`, `List` or `Map`, and finite `Float` when read from a `documents` dataset | `json` |
| `JSON` | `Str`, the text as given after a syntax check, with no equality or order | `text` |
| One-dimensional arrays | `List`, with `Null` for a `NULL` element | `list<T>` |

The column's `dialect` map records the exact SQL type and its modifiers. A
row is a `Map` from each column's field to its value. SQL `NULL` is a field
the map lacks, so a JSON `null` inside `JSONB` stays distinct from SQL
`NULL`. `NUMERIC` `NaN` and infinities,
arrays of `JSONB`, and arrays of more than one dimension return `0A000`, and
a timestamp outside the `i64` range returns `22008`. Invalid input returns
`22P02`. `JSON`, `JSONB` and arrays cannot be key or index
columns of a `table` dataset, and a range filter on an enum key stays in SQL's logical level,
since labels sort as text there. SQL never compares values of two different
SQL types through a core compare.

### UUID

The target representation stores each `UUID` as 16 bytes. Its byte order matches Postgres `uuid`
order and lowercase text order. A value uses 16 bytes instead of 36. Key
encoding adds a tag, a terminator, and one escape byte per zero byte. A key
uses 19 bytes plus any escape bytes instead of 39.

Every UUID version uses the same 16-byte layout. RFC 9562 encodes the version
inside those 16 bytes. A later UUID version needs nothing beyond a new
generator.

`uuidv7()` returns a version 7 UUID. Its first 48 bits hold creation time in
milliseconds. Its byte order follows creation time to the millisecond, up to
clock skew between nodes. `uuidv4()` returns a random version 4 UUID.

The current row codec uses canonical lowercase text for UUID columns
and converts it to 16 bytes for binary clients. New hidden row keys use
a version 7 UUID assigned once by the writer. Existing keys remain opaque.
Only `ORDER BY` promises an output order.

Time-ordered keys land on the table's last range. Load-based splits move
older keys off that range and leave new writes on it
([06-sharding-partitioning.md](06-sharding-partitioning.md#hotspots)).

## Statements

Each statement reads the dataset's catalog entry and description at its
snapshot and compares them at the versions read, so a concurrent `DROP`,
`RENAME` or `ALTER` makes the statement fail instead of writing into a
changed table.

| Statement | Compares, besides the catalog entry and description | Writes |
|---|---|---|
| `CREATE TABLE` | The catalog entry does not exist. The tenant's next id and the schema entry are unchanged. | Catalog entry, next id, and description |
| `DROP TABLE` | None | Deletes the catalog entry and the dataset's prefix |
| `INSERT` | Each new row's key does not exist | Each row |
| `UPDATE`, `DELETE` with a pinned primary key | Each pinned key at the version read, absent included, and each new primary key outside the matched keys does not exist | Each resulting row, and deletes each vacated primary key |
| `UPDATE`, `DELETE` with a scan | Each matched row and each row read through an index at the version read, each new primary key outside the matched keys does not exist, and no live entry above the snapshot in the scanned row or index range | Each resulting row, and deletes each vacated primary key |
| `SELECT` outside `BEGIN` | None | None |
| `SELECT` inside `BEGIN` | All keys and ranges read if the transaction writes | None |
| `ALTER TABLE ADD COLUMN` | Descriptor, scanned rows and range | Descriptor and backfill |
| `CREATE INDEX` | Free name, stable table and unique keys | Descriptor and entries |
| `DROP INDEX` | Stable descriptor | Remove descriptor and entries |
| Indexed writes | Stable definitions and entry owners | Replace entries with the row |
| `INSERT ... ON CONFLICT` | Stable primary key | Insert or update the row and its indexes |
| `SELECT ... FOR UPDATE` | Validate reads at commit if writing | None |

A read-only transaction returns its snapshot. A writing transaction validates
its reads at commit. `FOR UPDATE` uses optimistic validation. It takes no
physical lock and a stale dependency aborts the commit with `40001`.
`ON CONFLICT` supports one constant assignment to a non-key column.

An `INSERT` or `UPDATE` reads each new key outside its matched keys at its
snapshot first, and checks that no two rows write one key, so a key already
taken returns `23505` and only a key taken after the snapshot fails the
compare with `40001`. A pinned key's compare covers a key the statement found
absent, so an insert racing an update conflicts instead of slipping past it.
A scan statement pins every row it writes and every row it reads through an
index, so a concurrent delete or unindexed update of one of them conflicts,
and its range compare catches any other row that started to match. A deleted
row the statement did not write cannot change its outcome while its
predicate reads one row at a time. A statement whose outcome depends on
other rows, such as one with a subquery, validates those reads too.

| Outcome | SQLSTATE |
|---|---|
| A compare fails because another write landed | `40001` serialization failure |
| The commit's outcome is unknown | `40003` statement completion unknown |
| The snapshot fell below the history kept | `40001` serialization failure |
| The request's deadline passed | `57014` query canceled |
| An `INSERT` or `UPDATE` finds a new key taken | `23505` unique violation |
| A `NOT NULL` column receives `NULL` | `23502` not-null violation |
| A statement names a table the catalog lacks | `42P01` undefined table |
| `CREATE TABLE` names a taken name | `42P07` duplicate table |
| A transaction writes more than one log entry holds | `54000` program limit exceeded |
| A `SELECT` would buffer more than 100,000 rows | `54000` program limit exceeded |
| The node cannot read what the statement needs | `57P03` cannot connect now |
| The statement is outside the supported subset | `0A000` feature not supported |

A transaction larger than one log entry
([14-storage.md](14-storage.md#limits)) returns `54000` until the intent
protocol lands at level 4. `CREATE INDEX` and an `ALTER TABLE ADD COLUMN`
that backfills each commit as one transaction, with one compare and at
most one write per existing row. Each therefore covers at most about 1,000
rows.
`RETURNING` sends its rows only after the commit.
SQL evaluates `WHERE` with three-valued logic in its own logical level.
Predicates do not lower to core compares.

## Plans

The target relational plan includes scans, filters, projections, joins,
semi-joins, anti-joins, dependent joins, aggregates, set operations, distinct,
sorts and limits. An `IN` or `EXISTS` that is a top-level conjunct of `WHERE`
or of an inner join's `ON` becomes a semi-join, a `NOT IN` or `NOT EXISTS` there becomes an
anti-join that keeps `NULL` semantics, and any other subquery runs through a
dependent join, which checks that a scalar subquery returns at most one row.
A CTE is inlined only when it is not marked `MATERIALIZED`, has no side
effects, calls no volatile function, and is referenced once or marked `NOT
MATERIALIZED`. Otherwise it runs once.

### Row execution

The [plan contract](23-plan-semantics.md) separates a request's meaning
from its delivery cost. Every input reads the same transaction snapshot
and sees the same staged writes. Each scan and each dependent call records
its own dependencies for commit. A scalar subquery returning two or more
rows raises `21000`. An empty subquery yields null in scalar position,
false for EXISTS and false for IN, even for a null left operand.

Aggregate arguments with only outer column references belong to an outer
query. This implementation refuses them with `0A000` until it can place
their aggregate slots in that query. Arguments and aggregate ordering
expressions are classified together, including references inside subqueries.
Ownership is recorded during name resolution, before nested queries simplify
expressions or discard unused aggregate slots.
Columns belonging only to those subqueries do not determine aggregate ownership.
Local column arguments, mixed local and outer arguments, constant arguments,
uncorrelated subqueries, and correlated filters remain supported.

The [binder](../basisdb-sql/src/bind/scope.rs) assigns a slot range to each
relation occurrence. A capture carries its lexical depth and slot. A
derived table can see a left sibling only through a dependent input.
Inner and left LATERAL joins run the right program under each left row.
Outer joins track matches per occurrence, before the outer filter.
Set operators count equal rows with nulls grouped together.

The [search](../basisdb-sql/src/rows/region/search.rs) starts with a complete
order for each inner join region. Only pure, total conjunctions supply
probe keys. The executor can use a local predicate to seek within one input.
It rechecks the full predicate on the bound row. A null key cannot match
an equality probe. Nonlocal or fallible predicates keep their evaluation
boundary. An outer join, set operation or dependent program is a separate
input to any enclosing search.

A prefix records its visited occurrences, accumulated cost and a bound on
rows. Frequency counts estimate fan-out. Prune a prefix only if a previous
one covers the same occurrences with no more work and no greater bound,
or the prefix already costs as much as the incumbent. Estimates never
supply result rows. Restore source ordinals before the parent observes
them. ORDER BY uses the source ordinal to break ties, including when
selecting just the prefix needed by LIMIT and OFFSET.

The default statement budget allows 128 speculative choices shared across
dependent calls. Pass `Planner::new(0)` to `session::execute_with` to use
only the seed. `explored()` counts optional choices and `visits()` counts
row visits while extending inner join prefixes. The latter excludes
reading tables, collecting statistics and building hash buckets.

This implementation materializes rows and limits each join result to
4,194,304 value slots. Exceeding that limit returns `54000`. Integer AVG
uses exact sums and single rounding at the division scale. Transient
NUMERIC results can carry decimal text while retaining their logical
type. Ordering and equality use numeric values. General NUMERIC arithmetic,
window evaluation, recursive CTEs, USING, NATURAL joins and joins across
physical engines remain outside this implementation.

### Index access

The physical [seek](../basisdb-sql/src/index/access.rs) binds an equality
prefix and at most one range. A full non-null unique key becomes a point
read. Otherwise the longest usable equality prefix wins, then a range, then
the primary key on ties. An alternate path through a partial index must
prove its condition from the predicate. Without a usable path, scan the table.

An ascending component retains the original key encoding. A descending
component complements the whole prefix-free component, reversing its
order including the null sentinel. Seek bounds reverse with it. The
index description records descending fields explicitly. Older readers
cannot bind these descriptions. Avoid mixed-version use of such indexes.

A hash index accepts one equality key. Its bucket includes the complete
encoded value so a collision cannot change membership. A B-tree can use
both equality and range conditions. Only comparison-compatible keys can
narrow the scan. For example, decimal text cannot probe integer bytes.
A build-time row count informs the cost of multiple secondary probes.
That estimate never determines whether a row exists.

A bounded list of constants can yield several probes. Preserve the column
pairings in row-valued IN. Stop extending a prefix before its Cartesian
product would exceed 1,000 probes. Never truncate the row set.
The residual predicate runs on every candidate with SQL NULL semantics.

An independent `IN (SELECT ...)` over a scan, projection and local filters
can share a set within one statement. The set preserves the distinction
between no rows and a NULL element. A correlated or volatile expression
cannot enter this cache. The same equality check guards hash joins.

A nonunique entry stores its missing primary-key components in the suffix.
Reassemble the base address from the encoded components, fetch that row at
the same snapshot and validate the entry against it. A missing or misowned
row is a corruption error. When writes depend on this read, validate index
ranges for insertions and observed entries and rows for deletions or changes.
The [plan tests](../basisdb-sql/src/ir_cost.rs) check result equivalence
against a full scan and measure candidate counts independently of latency.

Running filters and decomposable aggregates at each range waits until a
benchmark shows the need for a shared scan expression below the dialect. A
faster executor must preserve rows, errors, ordering, dependencies and effects.

A `documents` dataset binds as a table with its key fields, each as `JSONB`,
and one `JSONB` column, `data`. Row index paths do not apply to it.
Predicates on its key fields and `data` run in SQL's logical level, where a
field that changes type between documents compares by SQL's rules, never by
key tag order or core compare rule 4.

## Transactions

A statement outside `BEGIN` is one transaction. If it fails with `40001`
before any row reaches the client, the session reruns it at a new snapshot
until the request's deadline. The rerun returns whatever the statement meets
then, such as `23505` for a key now taken. `BEGIN` to `COMMIT` runs as an
interactive transaction
([08-transactions.md](08-transactions.md#interactive-transactions)) and
returns `40001` to the client.

Prepared and simple queries validate the same top-level `FOR UPDATE`
clause. Describing a statement preserves the clause so a read-only
transaction can still reject it at execution. A prepared `LIKE` pattern
takes a nullable text parameter. A unique violation reports the table,
index name and conflicting key under SQLSTATE `23505`.

Each write transaction reduces to snapshot predicates and the final
edits to rows, indexes and descriptors. Both storage backends accept the
same validated batch. All its changes become visible at one revision.
A failed predicate publishes none of them. An unknown commit outcome
(`40003`) must be reconciled before retrying.

A write statement buffers up to 32,768 affected rows. The
[physical limits](14-storage.md#limits) apply to the entire transaction,
including earlier statements and index entries. Exceeding either budget
returns `54000` before proposal. Splitting a write would expose a prefix
and invalidate the snapshot checks. Identity reservations on published
tables commit separately and can leave gaps after an abort.

Every transaction is serializable
([08-transactions.md](08-transactions.md#guarantees)). A request for a weaker
level runs serializable, which the SQL standard allows. `SELECT ... FOR
UPDATE` is validated at `COMMIT` like any read and never blocks, and `SKIP
LOCKED` and `NOWAIT` return `0A000`.

Foreign keys, triggers, writes through views and advisory locks also
return `0A000` with a feature-specific message. Both the simple and extended
protocols reject these operations before changing rows or schema. View
writes previously returned `55000`.

After an error inside `BEGIN`, every statement returns `25P02` until
`ROLLBACK` or `ROLLBACK TO SAVEPOINT`. Rolling back to a savepoint discards
the writes since it and keeps the reads, since later statements may depend
on them.

Sequences and identity columns hand out values outside the user's
transaction, in blocks cached per node, so concurrent inserts never conflict
on a counter. A `UNIQUE` index allows many `NULL`s. A child write compares
the parent row's key at the version read, and a parent delete or key update
compares "unchanged since the snapshot" over the child index range, or the
child's row range when it has no index, so one of two racing transactions
fails.

The implementation reserves omitted identity values once per INSERT on
a published table. The reservation compares the table descriptor and
sequence version and advances the counter in a separate transaction.
Rollback of the row write leaves a gap. Only a known compare conflict
can retry. A counter for a newly created, unpublished table stays with
that table until commit. Node-level sequence caching remains a target.

## Protocol

The compatibility target includes the simple and extended protocols, with text and
binary formats for every supported type. Prepared statements, parameters and
portals behave as Postgres's do. When the node requires a client token, a
connection negotiates TLS before it sends the token as its password. Local
mode on loopback needs neither. The session accepts the `SET`, `SHOW` and
`DISCARD` commands drivers and `pg_dump` send, `COPY ... FROM STDIN` for
loading, and the parts of `pg_catalog` and `information_schema` that ORMs
and migration tools read, and nothing more.

### Current protocol limits

A simple-query message shares one transaction up to each explicit commit
or rollback. COPY resolves the visible table before accepting input and
uses that store until the load ends. Temporary relations are connection
local and cannot participate in a transaction with the permanent store.

Prepared statements and default text COPY have regression coverage.
The catalog derives table, column, index and dependency rows from the
transaction's pinned descriptors. A read-only transaction rejects mutations
before any identity reservation or COPY input. An ACCESS SHARE lock checks
the requested relations at the pinned revision. Concurrent DDL can proceed
while the reader continues to see the older revision.

The [qualification suite](../tests/sql/README.md) restores a plain table
dump and a whole custom archive into fresh PostgreSQL databases. Both
omit owners and ACLs. This coverage excludes general schema migration.
SERIAL and identity columns expose owned sequences over the actual
reservation keys. A dump reads the counter at the pinned revision.
A fresh sequence exports its start with `is_called = false`. A used one
exports the last reservation, including gaps left by rolled-back inserts.
Computing it from the maximum row value would lose gaps and confuse an
explicit ID with a reservation. Binary support and catalogs are partial.

The scalar routine subset supports bounded expressions
and has no access to the session command dispatcher. General PL/pgSQL
remains outside this contract.

## Out of Scope

These are outside the bar unless the captured corpus shows the reference
applications depend on them:

- Hosted-platform features around Postgres: auth, storage, realtime and
  row-level security
- Postgres extensions, such as `pgvector`
- Stored procedures, triggers, `LISTEN`/`NOTIFY` and data-modifying CTEs
- Isolation levels other than serializable

## Properties

| Invariant | Property | Where | Status |
|---|---|---|---|
| Conformance 1 | A captured query returns the rows Postgres returns | lab | pending |
| Conformance 2 | SQL answers match Postgres | `tests/sql/diff.sh` | pending |
| Semantics shared with SQLite | SQL answers match SQLite | cluster driver | checked |
| Protocol | A prepared statement answers as its simple query does | `basisdb-sqltest` property | pending |
| Transactions | A single statement reruns its serialization failures until its deadline | cluster driver | pending |
