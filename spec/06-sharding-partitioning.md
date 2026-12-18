# Sharding and Placement

BasisDB partitions physical dialects into ranges. Each range is one
Raft-replicated state machine with an explicit placement policy.

Local mode starts with one range and one replica. Distributed mode adds ranges
and replicas without changing transaction semantics.

## Range Descriptor

```text
Range {
    id
    physical_dialect
    start
    end
    raft_group
    replicas
    generation
    placement_policy
}
```

`[start, end)` is interpreted by the named physical dialect. A row-key span,
object-extent span, and columnar partition need not share one encoding.

For each dialect namespace, live range descriptors must be exhaustive and
non-overlapping.

## Replication

Each distributed range has an independent Raft group. A committed command is
applied in the same order on every replica.

Local mode uses a one-replica group. It may remove network hops, but it retains
the same log and state-machine invariants.

## Ownership and Fencing

One replica coordinates writes for a range. Ownership is fenced by the Raft
term and a monotonically increasing lease sequence.

```text
Lease {
    range_id
    replica_id
    raft_term
    sequence
}
```

Timeout measurement uses a monotonic clock. A bounded UTC interval is used only
when a lease protocol needs a real-time proof.

A stale owner cannot commit after a newer fence is durable. A read at a
timestamp requires the replica to have resolved that timestamp
([01-mvcc.md](01-mvcc.md#resolved-timestamps)).

## Splits and Merges

Ranges split when size, load, or recovery cost exceeds policy. A split:

1. chooses a boundary valid for the physical dialect;
2. records child descriptors and generations transactionally;
3. transfers state through snapshots or shared immutable files;
4. activates routing only after both children can serve;
5. retires the parent after stale requests are fenced.

BasisDB does not silently rewrite keys to spread a hotspot. Salting or
repartitioning changes access behavior and requires an explicit schema or
placement decision.

### Merges

Two adjacent user ranges are eligible when their combined size is less than
half the split threshold, their placement policy and physical format match,
and their watermarks are equal. Use the split policy's size accounting. The
lower watermark may advance through the ordinary retention rules when no
protection prevents it. Finish publishing each range's previous topology
change before starting another.

Two ranges with colliding pre-upgrade client session IDs remain separate
until those sessions expire. New sessions carry a range-specific identity
and their cached responses follow the data through the handoff.

The right range votes, and the left range's Raft log decides. The merge ID
identifies the same attempt across retries, leaders and snapshots.

1. **Prepare.** Each Raft group orders its write drain after prior proposals
   and refuses later writes with a retryable error. The right group drains
   at its fence. After seeing that fence, the left group records its drain
   for the same merge ID before deciding. Each group holds its membership
   fixed while its drain is active.
2. **Fence.** The right commits a fence naming the attempt, both ownership
   generations and the left range's start key. Applying it checks that the
   right still has the expected generation, has drained and has no other
   fence or membership change in progress. The right publishes a shared
   snapshot manifest at this committed boundary, reusing the manifest if a
   previous leader already published it. While fenced, its logical state and
   closed timestamp stay fixed. It can answer resolved historical reads
   through that timestamp and answer already-decided status queries. A later
   log entry still advances the applied index and last applied entry timestamp.
   Mutations, watermark and protection changes, and further topology changes
   receive a retryable refusal while the fence holds.
3. **Decide.** The left commits a merge naming the fenced source manifest
   and its digest, or an abort for the same merge ID. The first committed
   decision wins. Verify that the manifest names the expected right range,
   generation, fence and merge ID. Apply checks the expected left identity
   and generation, adjacency to the fenced source, drained state, equal
   watermarks and compatible placement and format. A failed precondition
   records an abort if the left can decide. A left range
   that is itself fenced can repeat a decision it already holds and defers
   deciding new attempts until the fence ends. The leftward order precludes
   a cycle of fenced ranges waiting for each other. On success, the left
   atomically installs the combined manifest and range state, extends its
   span, advances its generation and closes the merge entry's timestamp
   above the right fence's closed timestamp. It serves the new span after
   applying the merge and durably installing the state.
4. **Publish.** Range 0 compares both old descriptors and replaces them with
   the expanded left descriptor in one transaction. The same transaction
   records the retired right ID and span for status routing, including to
   descendants if that span later splits. The destination
   persists any pending publication so its next leader can repeat it. Data
   ranges enforce their committed generations and spans before proposing,
   again at apply, and after resolving a read. A delayed directory update
   can cause a retry while the data groups enforce the ownership decision.
5. **Resolve and retire.** The right queries the left for a committed
   decision, following the owner of the original left start key if the
   left range has merged away. An unfenced deciding range can answer an
   unknown attempt with an abort only after committing it. A timeout or
   missing quorum leaves the right fenced. A committed abort allows only
   the matching fence release, which resumes serving and advances the closed
   timestamp. A committed merge permits retirement once every current
   destination member has a durable manifest covering the merge entry,
   or a later handoff has already met that condition for a snapshot that
   includes the entry. Persist the retired range's tombstone before tearing
   down its runtime. Keep the source snapshot reachable until that durability
   proof holds, and collect objects only when their last reference is gone.

The left's committed merge transfers ownership of the right span. The fence
prevents simultaneous writes there before the right learns the outcome.
Historical reads from the frozen snapshot do not grant write ownership.
Merge decisions survive snapshots and subsequent splits and merges, so a
delayed request cannot reverse an earlier decision. Progress to retirement or
fence release assumes the groups can again form quorums and exchange messages.

## Range Directory

The range directory maps a physical-dialect key to its current range
descriptor. Directory records are versioned, replicated metadata.

Clients and nodes may cache records. A stale route returns the current
generation and destination. The caller retries the same idempotent operation.

Directory availability must not depend on one unreplicated process. The root
metadata set remains small and strongly replicated.

## Placement Policy

Placement constraints describe:

- replica count;
- required and prohibited regions;
- failure-domain separation;
- preferred leader locality;
- data residency;
- storage and hardware class;
- physical-engine capability.

Hard constraints fail when the cluster cannot satisfy them. Preferences may
affect cost without weakening a hard constraint.

The planner lowers locality requirements from Placement IR into range
descriptors. Operators can inspect the resulting decision.

## Transaction Routing

A single-range transaction commits through one Raft group. A cross-range
transaction uses the distributed protocol in
[08-transactions.md](08-transactions.md).

Range movement and splitting preserve transaction identity. A request routed
across a generation change either reaches the authoritative range or returns a
typed retry result. Children inherit the parent's closed timestamp, watermark
and pending transactions
([08-transactions.md](08-transactions.md#failure-cases)).

## Follower Reads

A follower serves a snapshot only when:

1. it has applied an entry that closes the snapshot's timestamp;
2. no pending transaction below that timestamp writes the keys it reads;
3. the requested schema and projections are available;
4. placement policy permits serving from that replica.

Geographic proximity is not a consistency proof.

## Hotspots

BasisDB can respond to a hotspot by:

- splitting at a measured boundary;
- moving the leader;
- adding replicas for safe reads;
- selecting a different physical projection;
- applying admission control;
- requesting an explicit repartitioning change.

The system reports which action it selected and why.

## Tests

Placement tests cover:

- exhaustive, non-overlapping ranges;
- split and merge during reads and writes;
- stale generation fencing;
- leader and replica movement;
- directory loss and recovery;
- hard locality and residency constraints;
- follower closed-timestamp enforcement;
- cross-range transactions during topology changes;
- local one-replica recovery.

For merges, the ownership model must check exactly one owner per key after
every committed topology transition, including when the directory is stale.
A separate progress check restores quorums and message delivery, then
requires the attempt either to retire the source or to release its fence
and leave both ranges serving. Crash each leader at the fence, snapshot
publication, decision, directory publication and retirement boundaries. Race
splits on either range and check current reads, historical reads and retried
writes throughout the handoff.
