# Signed SQL integer bounds

For every triple of signed 64-bit integers, the verified
[`fits_integer`](../../../basisdb-sql/src/catalog/width.rs) body terminates
and returns true exactly when the value lies in the closed interval between
the given bounds. The [specification](Spec.lean) defines signed values by
two’s-complement interpretation. The [proof](Proof.lean) covers every input
bit pattern and both paths through the short-circuiting comparison.

From the BasisDB root on x86-64 Linux with Google Anneal 0.2.0-alpha.18, run

```sh
python3 spec/anneal/verify.py --unit width /tmp/bdb-width
```

Choose a fresh directory. The verifier copies the entire Rust module into
the proof unit. The receipt binds the module hash and records kernel replay
and assumptions. The proof depends on the pinned compiler capture and
Anneal’s experimental pointer-free MIR semantics. Selecting the bounds in
the SQL binder, parsing integers, storing rows and compiling the deployed
binary remain outside this theorem.

A negative control changes only the inclusive upper bound in a fresh copy
of the Rust module. At the maximum value, the changed function rejects a
valid integer. The same proof must fail at the changed MIR comparison.

```sh
python3 spec/anneal/verify.py --unit width --extract-only /tmp/bdb-width-control
cd /tmp/bdb-width-control
sed -i 's/value <= max/value < max/' lib.rs
cargo anneal verify --request request.json --paranoid-quorum \
  --lean-memory-mb 6144 --receipt-out receipt.json
```
