# Plan semantics

**A plan may change how an operation runs only within the behavior its caller
can observe.** A query has a meaning before a planner estimates any costs.
A search with zero budget must already have a legal implementation.

This is a design contract and a [checked Lean model](lean/Plans/Core.lean).
The [Rust row planner](../basisdb-sql/src/planner.rs) implements the
[SQL subset](16-sql.md#row-execution) described below. The
[inner join experiment](../bench/design/egraph/examples/joins/README.md)
explores both sides of a partition. The runtime builds one input at a
time and retains the binding order for output.

## What the representation must express

Take any dialect with a set of typed operators. For each operator, give the
result type, a finite list of input types, and an interpretation of the
operator given the meanings of its inputs. Operator families can carry
parameters such as a schema, literal, column binding or catalog identity.
There is no fixed maximum number of inputs, columns, tables or operators in
the formalism. Resource limits belong to a particular implementation.

A **sort** is everything a parent needs to know to use a child correctly.
For SQL this includes the lexical scope, result shape and relevant effects.
For instance, a row with a nullable field differs from an optional row.
A child's scope can differ from its parent's. Each port declares its own
sort. The only way to build a term is to fill every port with a term of
that sort.

```text
op       : (s₁, …, sₙ) → s
childᵢ   : Term(sᵢ)
────────────────────────────────────
op(child₁, …, childₙ) : Term(s)

⟦op(children)⟧ = meaning(op)(⟦child₁⟧, …, ⟦childₙ⟧)
```

A node with no inputs can be a literal, reference or read. A unary path is a
pipeline. Several inputs give joins, branches or dependent programs.
A name bound once and referenced twice denotes sharing. Two copies of a
volatile computation may behave differently. Binding identities distinguish
these cases. A recursive reference names a bound variable in a finite term.
Its meaning can involve an unbounded number of steps.

This follows the [dialect boundary](07-sql-kv-unification.md#levels) and
the idea of [typed regions in MLIR](https://mlir.llvm.org/docs/LangRef/#regions).
The surface grammar, logical semantics, transaction effects, placement
and physical execution can evolve separately. A new dialect supplies its
own signature. No generic operator may accept unexplained SQL text.

### Why this is general

Any finite, well-sorted operator tree embeds by translating each node and
its children. A graph with observable sharing needs explicit bindings.
The `unique` theorem says local interpretations determine the interpretation
of every finite term. The `lower` theorem says a translation that commutes
with each operator's interpretation preserves the entire program. Its
premise is the local proof each dialect owes, including binders.

[Recursion](lean/Plans/Recursion.lean) tests computational expressiveness
independently of the SQL grammar. It compiles every program of the
[two-counter machine CM2](https://doi.org/10.4230/LIPIcs.FSCD.2022.16)
to a lookup and three typed projections of a working row. The projections
use columns, naturals, successor, truncated predecessor and a zero test.
The program counter selects the next projection. A missing instruction halts.
`simulate` proves one step equal for every program and configuration.
`everyPrefix` lifts this to every finite observation bound, distinguishing a
running computation from a halted one. The construction assumes unbounded
natural numbers and iteration. A deployed machine has finite resources.

Computational expressiveness does not supply a PostgreSQL parser, type
resolver, catalog, protocol or execution engine. In particular, an operator
whose semantics are unspecified cannot become executable by assigning it a
name. An unimplemented SQL operation remains an explicit refusal.

## What an implementation owes

For a bound request q and input world w, define ⟦q⟧(w) as a **nonempty**
set of permitted observations. Include failures. For a stream include
observable prefixes, cancellation, termination and divergence as required
by the dialect. A world provides parameters, captures, transaction state,
catalog versions, snapshots and any relevant external inputs. Bind a stable
clock once at its documented scope. Represent a volatile action at each
occurrence. Fixing a world must never erase possible conflicting histories.

```text
Implements(p, q)   iff   ∀w. ⟦p⟧(w) ⊆ ⟦q⟧(w)
Candidate(q, d)    =     (p, proof of Implements(p, q), proof of Provides(p, d))
```

Nonemptiness rules out the empty set as an implementation. An error or a
diverging run is legal only if the contract allows it. For a deterministic
request, `deterministic` gives exact equality for every observed result.
For an unspecified order, a physical plan may select a permitted order.
Preserve the full relation between outcomes when a caller can distinguish
choices. For a randomized contract with specified probabilities the
observation must include the distribution. Support alone is insufficient.

A builder states its children's demands and supplies one local proof.
For **all** admissible child implementations that deliver those demands,
the assembled program must meet both obligations above. This matters when
a parent can observe which rows arrived first, how often a child executed,
or what happened before an error. `assemble` composes those proofs.
`compile` builds a complete seed by induction given coverage for the
admitted operators and demands. Coverage is a premise. Capability admission
must reject a missing constructor before search starts.

### Ownership of meaning

The binder resolves each name, cast, overload, collation, parameter, outer
reference and result column once. Preserve type modifiers, field order,
duplicates and column labels. The logical operator owns its meaning,
including errors, evaluation scope and visibility. The transaction layer
owns validation and atomic publication. A physical operator owns its
delivery guarantee. The cost estimator owns none of these facts.

A demand can specify ordering with null placement and peer keys,
partitioning, site, batching, rewindability or execution mode. Global
ordering required by SQL remains part of the meaning even if a local order
also appears as a demand. A placement restriction required by policy cannot
be exchanged for a cheaper site. A snapshot or authorization mismatch
makes a candidate inadmissible, regardless of its estimated cost.

## SQL construction

The following are construction obligations for the dialect. The
[scoped terms](lean/Plans/Scope.lean) and [operator interpretations](lean/Plans/Relations.lean)
exercise a subset. They are deliberately separate from the list of
[implemented SQL statements](16-sql.md#statements).

**Values and expressions.** Give a scalar program its input environment,
typed result and possible errors. Keep SQL null distinct from a missing
field, JSON null and an empty relation. Predicates have true, false and
unknown. WHERE keeps true. A check constraint rejects false. Branches such
as CASE select which computation runs. A total projection can move through
a filter by substitution (`push`). The proof does not cover a cast that
can throw, a volatile call or a security barrier.

**Bags and streams.** A bag assigns an occurrence count to each row.
Projection adds counts of equal outputs. UNION ALL adds counts, INTERSECT
ALL takes their minimum, and EXCEPT ALL takes truncated subtraction.
DISTINCT collapses positive counts to one using the bound row equality.
Grouping treats nulls as peers where ordinary equality yields unknown.
An order-sensitive parent must receive a stream satisfying the order it
needs. Preserve ties, collation, direction, offset and WITH TIES semantics.
Do not infer a unique first row from a non-unique sort key.

**Dependencies.** For an outer scope Γ and row types A and B, the ports of
a dependent join have the following shapes.

```text
left    : Γ → Rows A
right   : (Γ × A) → Rows B
apply   : Γ → Rows (A × B)
outer   : Γ → Rows (A × Optional B)
```

Evaluate the right input for each occurrence on the left. A left outer
join emits one absent right row for each unmatched occurrence. A full join
also emits unmatched right occurrences. ON determines matches before null
extension. WHERE sees the extended rows. Removing a dependency requires
independence over every relevant outer binding, plus safe evaluation
multiplicity. `independent` proves the pure case. `correlated` interprets a
typed [LATERAL](https://www.postgresql.org/docs/19/queries-table-expressions.html#QUERIES-LATERAL)
term for every input list.

**Subqueries.** EXISTS tests nonemptiness. A scalar subquery returns null,
one value, or cardinality error `21000`. A membership mark folds equality
using three-valued OR, starting at false. Negation preserves unknown.
Consequently a plain anti-join cannot in general implement
[NOT IN](https://www.postgresql.org/docs/19/functions-subquery.html).
ALL uses three-valued AND with true on empty input. A semi-join retains
each qualifying left occurrence only once irrespective of right duplicates.

**Aggregation and windows.** Form grouping keys and their grouping-set
identity before folding each group's bag. A global aggregate has one group
on empty input. GROUP BY can have none. Preserve FILTER, DISTINCT, aggregate
ordering, transition state and finalization. A partial aggregate requires
a proof for its merge operation, including overflow and rounding.
Windows preserve input occurrences and evaluate a frame per occurrence.
Partition, order, peers, frame bounds, exclusion and empty-frame behavior
belong to the window. A local sort need not deliver a global order.

**Sharing and recursion.** A materialized binding has one evaluation with
a defined lifetime. An inline occurrence can run independently only when
its effects allow that. A [recursive CTE](https://www.postgresql.org/docs/19/queries-with.html)
binds an initial bag and a step consuming a working frontier. UNION removes
duplicates within the next frontier and against prior output. UNION ALL
retains them. Model cycle detection and search order as explicit state.
A bounded observation with work left is pending, never a successful partial
answer. The search budget limits planning only.

**Effects and sessions.** Sequence commands by passing state and failures
to their continuations. Preserve delivered rows, command tags, SQLSTATE,
the transaction's status, committed effects and retry obligations. A
savepoint restores staged edits while retaining the dependencies already
observed and nontransactional effects such as sequence allocation.
`associate` and `restore` check this state-passing model. A full session
also models catalog mutations, constraints, triggers, prepared parameter
types, cursors, COPY, backpressure, cancellation and disconnects. Correlated
writes, external functions and protocol interactions require explicit
ordering and effect contracts.

### Storage and other dialects

A scan promises data at a snapshot plus validation sufficient for the
[transaction contract](08-transactions.md). Physical footprints may differ.
A point seek must account for absence. A range must account for rows that
can appear, disappear or change eligibility. A covering projection needs
all required fields and an applicable freshness certificate. A partial
index needs the implication from query predicate to index guard and
evaluation of the residual predicate.

[Access](lean/Plans/Access.lean) constructs scans and filtered index reads
at a demanded site. For any row type, `residual` proves that filtering the
covered entries preserves the complete list, including duplicates. The
example assumes an index snapshot in base order. A differently ordered
index must prove bag equality and meet any separate order demand. Neither
index maintenance nor concurrent validation follows from this lemma.

The same interfaces can describe a KV conditional mutation, document path
update, object range read, distributed aggregate or vector lookup. Supply
each dialect's observation type. In particular an approximate nearest
neighbor result cannot satisfy an exact request just because it is fast.
Cross-dialect composition must follow the
[lowering contract](07-sql-kv-unification.md#the-lowering-contract)
without introducing a private consistency model.

## Search without a rewrite phase

A memo entry belongs to a semantic goal and a physical demand. Include
binding scope, parameters, catalog and snapshot assumptions in its validity
domain. A hash locates an entry. A typed identity or checked implication
justifies reuse. `reuse` states the direction of both implications.
Two-way refinement permits equivalence classes. One-way refinement permits
substitution only in the proved direction.

For a pure inner join region the binder can give each relation occurrence
a bit. Fix the predicate set, equality semantics and output slot mapping.
Now a subset names a subproblem. Disjoint partitions enumerate constructions
directly. A self-join needs separate bits. Outer joins, set differences,
dependencies and effects retain their own constructors. Equal alias masks
alone do not make them interchangeable.

Keep a complete, legal incumbent. A producer may supply any finite prefix
of further certified candidates. `minimum` and `stop` establish legality
and lowest estimated cost among the seed and the candidates examined.
`resume` and `more` allow continuing the same search without worsening
that estimate under a fixed cost function. No theorem assumes accurate
statistics, a globally optimal plan or complete enumeration. A plateau is
not evidence that search has finished.

One winner per key suffices only when substituting a cheaper child cannot
increase parent cost. Distinct order, location, reuse, memory or startup
requirements can justify different winners. Include the distinguishing
requirement in the key or retain nondominated alternatives. If no valid
seed exists, return the dialect's typed error. A failed execution is never
a request to silently retry another plan.

## Checking the contract

From `spec/lean` with Lean 4.31.0 and Lake installed, run the build.
It checks the proofs and compile-time examples without a database.
Two `#check_failure` examples deliberately produce informational type
mismatches. The build fails if either scope or site mismatch is accepted.

```sh
lake build
```

For comparison, point `psql` at a disposable PostgreSQL 19 database through
its usual client settings. The executable sends read-only queries. It checks
rows, nulls and SQLSTATE, then compares eight counts on every ordered pair
of nullable lists of length at most two over null, zero and one.

```sh
lake exe checkPlans
```

The [wire comparison](../tests/sql/plans.py) sends the same 169 pairs to
PostgreSQL and the Rust node, using VALUES instead of arrays. Each server
must match all eight counts computed by Lean for each pair. Run it from
the repository root with the [qualification prerequisites](../tests/sql/README.md).

```sh
python3 -B tests/sql/plans.py
```

The proof boundary ends at the Lean definitions. The Rust binder must still
establish the declared sorts. Each executor must refine its interpretation.
Snapshot, placement and transaction certificates must be tied to the actual
catalog and storage state. Protocol and failure histories require separate
verification. Passing this model is not a SQL compatibility release.
