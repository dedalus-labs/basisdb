---
name: rust
description: Write, review or change BasisDB Rust by following docs/style/rust.md. Use before you add or edit any .rs file.
---

# Rust

Read [`docs/style/rust.md`](../../../docs/style/rust.md) before writing.
It is the contract. This skill only points to it.

| When the change | Read |
|---|---|
| can fail | [Fail closed with a typed error](../../../docs/style/rust.md#fail-closed-with-a-typed-error), [Declare facts](../../../docs/style/rust.md#declare-facts-decide-errors-where-they-happen) |
| recovers stored data | [Never cut acknowledged data quietly](../../../docs/style/rust.md#never-cut-acknowledged-data-quietly) |
| locks, waits or selects | the four sections from [Hold no async lock across an await](../../../docs/style/rust.md#hold-no-async-lock-across-an-await) |
| encodes bytes or a format | [Store bytes as bytes](../../../docs/style/rust.md#store-bytes-as-bytes), [Version with releases](../../../docs/style/rust.md#version-with-releases-not-fields) |
| adds a name, a type or a branch | [Branch on data](../../../docs/style/rust.md#branch-on-data-not-on-cases) |
| claims to be faster | [Measure in syscalls and time](../../../docs/style/rust.md#measure-in-syscalls-and-time) |

Before you commit, run these checks, which CI runs too, and fix what they report:

    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --locked -- -D warnings
    cargo test --workspace --locked
    ci/check-headers.sh

The Cargo commands do not build or test the standalone crates under `bench/`
and `benchmarks/`, here or in CI. For those, run the first three in the
crate's own directory, without `--workspace`.

When a review settles a question the guide leaves open, add the answer to
`docs/style/rust.md` in the same change, with a BasisDB example.
