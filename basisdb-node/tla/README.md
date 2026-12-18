# RangeOwnership TLA+ Model

`RangeOwnership.tla` checks BasisDB's range ownership protocol: proposal and
apply validation on splits and fences, moves, concurrent and chained merges
(`ProposeFence`, `ApplyFence`, `DecideMerge`, `AbortMergeOnRequest`,
`PersistMergeManifest`, `Retire`, `ReleaseFence`), replica tombstones across
split restarts and moves, drained-range checks for pending transactions and
deferred entries, range 0 directory publishing, stale cached routes, leader
crashes at any step, and a lossy, duplicating network.

A merge starts with matching voter sets and no outstanding work on either
side. The right range includes its fenced voter set in each request. If a
move changes the left voter set before the decision, the left range aborts
even when the number of voters stays the same.

Each range's Raft group is modeled as an atomic, totally ordered state machine.
Raft internals are checked separately in `dedalus-labs/raft`.

## Running TLC

From this directory, with Java 21 and `tla2tools.jar` installed:

```bash
java -XX:+UseParallelGC -cp tla2tools.jar \
  tlc2.TLC -workers auto -config RangeOwnership.cfg RangeOwnership.tla
```

For a bounded simulation, add `-simulate num=2000 -depth 100` and use
`-workers 1` to make the trace count independent of the host.

## Merge implementation

- `merge.rs` selects adjacent ranges and retries the decision after a leader change.
- `command.rs` records the fence, abort, and release in the range logs.
- `runtime/merge.rs` checks the fenced manifest, watermark, and exact Raft
  configuration before installing the combined range.
- `topology.rs` checks ownership across independent restarts of both leaders.
