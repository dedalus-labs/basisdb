# Delete range membership

A point write conflicts with a delete exactly when at least one original
range contains its key. Validation can merge ranges because it asks only
that question. Execution still needs the individual operations and counts.

## Proof

[Spec.lean](Spec.lean) defines membership independently using the original
included, excluded and unbounded endpoints. Its `indexCorrect` contract
quantifies over arbitrary finite lists, keys and sorted tie orders.

[Mir.lean](Mir.lean) verifies the [Rust merge decision](../../../basisdb-mvcc/src/txn/union.rs)
on all nine pairs of orderings. The function terminates, preserves caller
memory and returns exactly one of three actions. A strict gap starts a new
span. A contained span changes nothing. An overlapping or touching span
that reaches farther extends the retained end.

[Domain.lean](Domain.lean) proves by induction that these actions preserve
membership and leave strictly separated spans. Their ends increase, so
the search predicate is partitioned. At any valid partition point, only
the first span to its right can contain the key. [Proof.lean](Proof.lean)
ties both results to the same decision function in Anneal's checked claim.

## Boundary

Anneal compiles the production decision module byte for byte as a standalone
crate. The theorem assumes the cut order described by `Spec.Keys`, a sort
that retains exactly the nonempty spans, and the standard partition-point
contract. It models the in-place scan as a fold. Rust's byte ordering,
allocation, sorting, `dedup_by`, binary search and the glue in
[txn.rs](../../../basisdb-mvcc/src/txn.rs) remain outside MIR capture.

The [adapter tests](../../../basisdb-mvcc/tests/writes.rs) compare the
actual index with `RangeBounds::contains` for all pairs of ranges over
eight byte strings, including empty keys, prefixes, NUL and 0xff. Other
tests compare mixed branches with a linear oracle and check individual
delete counts. These tests cover the adapter on finite inputs.

## Reproduce

From the repository root with Google Anneal 0.2.0-alpha.18 on x86-64
Linux, choose a fresh directory and run

```sh
python3 spec/anneal/verify.py --unit deletes /tmp/bdb-delete-proof
cargo test --locked -p basisdb-mvcc --lib --test writes
```

The verifier checks the Rust and Lean source hashes and requires four
replay kernels, no taints, no specification warnings and no admitted
proofs. This is an experimental Profile v2 result under Anneal's compiler
capture and Lean trust assumptions. It does not certify a release binary.

For a negative control, discard an extension in a temporary copy.

```sh
python3 spec/anneal/verify.py --unit deletes --extract-only /tmp/bdb-delete-control
cd /tmp/bdb-delete-control
sed -i 's/Ordering::Greater => Merge::Extend/Ordering::Greater => Merge::Contained/' lib.rs
cargo anneal verify --request request.json --paranoid-quorum \
  --lean-memory-mb 6144 --receipt-out receipt.json
```

Expect exit 1 and `proof_failed` in the audit of the returned variant in
`Mir.lean`. A timeout or capture failure does not count.
