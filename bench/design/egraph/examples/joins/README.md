# Choosing joins by input set

**Invariant.** Every plan for the same set of input occurrences returns the
same rows with the same multiplicities. Statistics and the search budget can
only change the work. This experiment covers pure inner equality joins.

## Representation

In one bound query, give each occurrence of a relation its own bit. Give
columns equated by the query one common output slot. The four inputs here
form a cycle.

```text
A(x,y)     B(y,z)     C(z,w)     D(x,w)
```

An [input bag](bags.rs) records which slots it supplies. Joining two bags
requires equal, non-null values in every shared slot. A null in a private
slot survives. Each pair of matching rows contributes one output row.

[Search](search.rs) gives each set one class. A singleton reads an input.
For a larger set, pick a nonempty proper subset and take its complement.
Their union is the parent, neither child can include an alias from the
other, and both are smaller. No rewrite pass is needed. Swapping children
costs the same for this executor, so we visit one orientation.

Each new class gets one complete construction for free. The budget counts
additional partitions across all classes. Zero gives one executable tree
in linear work. A new partition can introduce more mandatory children.
This is a deterministic search limit, not a deadline. Each run starts
from scratch. Exact enumeration still grows exponentially.

## Experiment

The same partition stream feeds two consumers. The memo retains the
cheapest construction per set. The e-graph unions alternatives and extracts
a plan after rebuilding. Cost is the number of row pairs tested by a nested
loop. With a fixed estimate per set, every parent sees the same estimated
child size regardless of the child's plan. This makes one winner sufficient.

Run from `bench/design/egraph` with the pinned Rust toolchain.

```sh
cargo run --locked --release --example joins
cargo test --locked --release --example joins
lean examples/joins/Joins.lean
```

For the reference check, point `psql` at a disposable PostgreSQL database
using its normal connection settings. The test runs one read-only query
over inline values. Use Lean 4.31.0 for the proof.

```sh
cargo test --locked --release --example joins -- --include-ignored
```

## Results

The first tree joins C with D on a constant, producing 1,024 rows. The
best tree joins D with A and C with B, then joins those two small results.
Every tree returns two copies of the same row. The tab-separated trace
uses bits 1, 2, 4 and 8 for A, B, C and D.

- **Perfect counts** come from executing every subset before search.
  They provide a control. With two extra partitions the plan takes 352
  pair checks. Five more leave it there. At eight it reaches 230 and at
  eleven it reaches the minimum of 196.
- **Bound** uses only input summaries. For each output slot, take the
  smallest distinct count among its sources, counting null as a value.
  Multiply those sizes to bound the number of assignments. Each assignment
  occurs at most as often as the product of the peak row multiplicities.
  The bound estimates 216 checks and chooses the 196-check plan here.
- **Smallest input** estimates every join by the size of its smallest
  input. It predicts 201 checks for a plan that performs 3,360.
- **Flat** estimates one row everywhere. The memo retains the first tree
  on ties and performs 4,288 checks. Tied plans can differ across extractors.

The second trace measures planning alone with synthetic subset estimates.
For ten inputs both consumers considered 1,023 classes and 28,501 joins.
Median planning time over 21 local release runs on an Apple M5 Max was
0.397 ms for the memo and 4.33 ms for the e-graph. These are measurements
of this example. They exclude database I/O, statistics collection and query
execution. The original engine placement benchmark uses a different workload.

## Verification and limits

[Tests](tests.rs) check all 120 ordered trees on the cycle, compare 1,000
triples of nullable bags with PostgreSQL and vary budgets and estimates.
[Lean](Joins.lean) proves multiplicity is invariant under any permutation
and grouping of the leaves for a fixed assignment and symmetric compatibility
predicate. The proof assumes the same leaves. It does not verify the Rust
enumerator, executor, estimates or SQL binding.

The model has four output slots and up to sixteen aliases. An SQL binder
would have to establish the equality slots and restore the requested
projection. Outer joins, volatile or fallible expressions and correlated
references need separate semantics. If consumers require sorted output or
a particular location, key the memo by those requirements as well.
