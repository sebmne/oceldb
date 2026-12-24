# A shared algebra for oceldb

**Status — prototype.** This note describes an isolated Rust implementation
and a proposed integration into [`oceldb-core`](crate-layout.md). The API
examples below run against the prototype. The working tree continues to
evolve independently.

An object participates in three events, `A → B → C`. A query selects
`A` and `C`. Do they directly follow each other? In the original trace,
`B` still separates them. In a log restricted to the selection, `C` is
the next event after `A`.

The [ordered OCEL model](ocel.md) determines both answers. The goal of
the shared algebra is to express that distinction once so that record
access, queries and filters agree whenever they use the same context.

## Architecture

```text
         Record API           Query             Filter
             │                  │                  │
             └──────────────────┼──────────────────┘
                           algebra/
                               │
                            store/
```

The diagram shows dependencies for shared operations. A simple record
lookup can still use the store directly.

| Layer | Responsibility |
|---|---|
| Store | Read typed keys, columns and fibres. Choose a scan or an indexed search. |
| Algebra | Define membership, traversal, order, state and restriction on one OCEL. |
| Record API | Resolve field names, check log identity and return borrowed handles. |
| Query | Resolve bindings and predicates, plan paths and produce Arrow results. |
| Filter | Evaluate selections on the original OCEL and consume the resulting restriction. |
| Mining | Aggregate steps into a DFG, compute statistics and test queue hypotheses. |

### Proposed Rust modules

The prototype keeps the algebra private. These are the files under
`src/algebra/` in the study, plus the newer `ranks.rs` to retain during
integration.

| File | Rust representation | Meaning |
|---|---|---|
| `mod.rs` | Crate-private exports | Entry point for the other modules |
| `set.rs` | `Set<X>` | Subset of one sort with a known universe |
| `func.rs` | `Func<'a, X, Y>` | Borrowed function, image, preimage and optional fibre index |
| `pairs.rs` | `Pairs<X>` | Distinct destinations per origin, composition and bounded reachability |
| `ranks.rs` | `Ranks<X>` | Highest reachable rank per record, added in the working tree after the prototype |
| `truth.rs` | `Truth<X>` | Three-valued predicates and existential quantification |
| `order.rs` | `runs`, `transitions` | Collapse equal consecutive keys and visit boundaries between runs |
| `time.rs` | `Cut`, `state_at`, `elapsed` | Prefix boundaries, effective state and elapsed time |
| `schema.rs` | `Functions<'a>` | Connect the OCEL's named arrows to columns and indexes |
| `trace.rs` | `Trace<'a>` | Ordered event participations and neighbours of one object |
| `restriction.rs` | `Restriction<'a>` | Event and object masks, induced occurrences and restricted steps |

The prototype moves `Rows` and `Form` into `query/`. They track nested
filters and dispatch execution according to the shape of the result.
The algebra retains an origin identity in `Pairs`. It can preserve
correlation without knowing a binding name, filter depth or Arrow schema.

Rust marker types prevent passing `Set<E>` where `Set<O>` is expected.
They do not distinguish two snapshots. The preview checks that both
selections refer to the same snapshot before combining their keys.
Clones share that identity. Two independent logs with identical sizes
still have different identities. Within a set, `domain_len()` gives the
size of its universe and `len()` gives the number of selected members.

## Algebraic rules

### Keep the identity needed by the question

For a map $f:X\to Y$, the image collects distinct targets and the
preimage collects all sources whose target belongs to a selection.
For example, the events of objects $S$ are

$$
\mathsf{event}[\mathsf{object}^{-1}[S]].
$$

Keep the object alongside the event when the question concerns each
object separately. Two objects can share an event and have different
successors. Projecting to a single event set loses this information.
The [query algebra](algebra.md) explains how result identity affects
counting and traversal.

For a partial map, an undefined source belongs to neither the preimage
of a set nor the preimage of its complement. For instance, a link with
no qualifier satisfies neither `qualifier == "load"` nor its negation.
`Truth<X>` stores disjoint true and false sets. Negation swaps them.
For an existential test on a declared field, one true assignment suffices.
An empty history gives false. An undeclared field remains unknown.

### Derive directly-follows from ordered participations

The set of distinct participations is

$$
P=\operatorname{im}\langle\mathsf{object},\mathsf{event}\rangle
\subseteq O\times E.
$$

For each object $o$, order its distinct events $E_o$ by the
[event order](ocel.md#order-and-equality). Its successor function is

$$
\operatorname{next}_o(e)=\min\{e'\in E_o \mid e\prec_E e'\}.
$$

An empty candidate set yields `None`. Every defined successor gives one
occurrence $(o,e,\operatorname{next}_o(e))$. For $n$ distinct events
the trace has $\max(0,n-1)$ steps. Two different events of the same
activity or timestamp remain distinct.

```text
Event keys on links       A A B B C
Distinct trace            A   B   C
Steps                     A → B → C
Restricted to A and C     A ────→ C
```

The store already keeps an object's event keys in event order, one per
link. Every equal key occurs in a single run. Each pair of adjacent runs
has exactly one boundary, so the iterator can emit a step whenever the
key changes. This takes one pass and constant auxiliary space. Applying
this rule to an arbitrary set iteration would require a separate order
guarantee.

### Share the boundary between state and trace reads

A cut partitions an ordered fibre into a prefix and a suffix. The last
record of the prefix and first record of the suffix are neighbours when
both exist. For a history only the last record of the prefix is needed.

| Cut | Prefix | Step spanning the cut | State read |
|---|---|---|---|
| `Cut::Before(t)` | Time strictly below $t$ | $s < t \le e$ | `value_before` |
| `Cut::Through(t)` | Time at most $t$ | $s \le t < e$ | `value_at` |

Here $s$ and $e$ are the step's source and target times. A zero-duration
step appears in the trace and spans neither cut. At an instant shared by
several events, the cut keeps all ties together. Recorded tie order alone
cannot establish causal priority.

Initial assignments precede every timestamp. The last assignment at an
instant wins an inclusive read. A strict read excludes the entire group.
This also works at the smallest signed timestamp without subtracting a
microsecond. [History semantics](ocel.md#initial-values-and-history)
define the result when no assignment applies.

The prototype shares `Cut` across traces and histories. The store can
search event keys indirectly and read dated assignments contiguously.
This leaves room for different physical searches without a common
`Timeline` trait. Durations use timestamp differences because order
alone cannot distinguish a one-second gap from a one-hour gap.

### Restrict before recomputing neighbours

For a span $X\xleftarrow{f}M\xrightarrow{g}Y$ and allowed endpoints
$A\subseteq X$, $B\subseteq Y$, the surviving occurrences are

$$
M'=f^{-1}[A]\cap g^{-1}[B].
$$

One implementation serves both E2O and O2O. It checks both endpoints in
one pass and retains duplicate occurrences, direction and self-loops.

```rust
// Inside Restriction
pub(crate) fn links(&self) -> Set<L> {
    induced(self.store.links(), &self.events, &self.objects)
}

pub(crate) fn relations(&self) -> Set<R> {
    induced(self.store.relations(), &self.objects, &self.objects)
}
```

For a selected subset $S$ of a trace $X$, every surviving original
neighbour pair remains adjacent.

$$
\operatorname{adj}(X)\cap(S\times S)
\subseteq \operatorname{adj}(S).
$$

Equality holds exactly when $S$ has no gaps between retained events.
This gives a planner rule for predicates applied to **both endpoints**.
Keeping whole objects or a contiguous time window preserves adjacency
within each retained trace. An activity predicate can introduce gaps.
An overlap query needs separate treatment because a step can cross a
whole window with both endpoints outside it.

## Prototype API

```rust
let sheet = ocel.object("sheet-42").unwrap();

for step in sheet.directly_follows() {
    let object = step.object();
    let source = step.source();
    let target = step.target();
    let elapsed = step.elapsed();
}

let before = sheet.step_before(t);
let at = sheet.step_at(t);
let prior_stack = sheet.value_before("stack", t)?;
let current_stack = sheet.value_at("stack", t)?;
```

For a removal decision at time $t$, the strict cut includes steps ending
at $t$. An inclusive cut would already exclude the removed object from
that step. The set of spanning steps measures observed occupancy. Deciding
which objects were waiting or eligible requires additional evidence.

```rust
let q = Query::new(&ocel);
let events = q.events().with_activities(["drop", "lift"]);
let objects = q.objects().with_otype("sheet");
let kept = filter::preview(&events, &objects)?;
let counts = kept.counts();
let steps = kept.directly_follows();
```

The preview evaluates two unbound paths against the original OCEL,
obtains key sets directly and recomputes steps on the restriction.
Handles returned by a step still navigate the original log. The preview
does not write a store. A production filter can consume the same masks
when materializing a [sublog](ocel.md#restricting-a-log).

## Verification and performance

The standalone prototype passed 99 library and integration tests and 56
documentation examples. The 99 tests also passed in release mode and
with default features disabled. The suite covers a subset of the
development tree. The study has its own API guide and test files outside
`src/`.

Checks included all 9,841 sequences of length zero through eight over
three symbols and all 256 pairs of event and object masks on a fixture
with four events and four objects. Independent reads checked occurrence
counts, new neighbours, ties, long histories and timestamp limits.

The Enron OCEL contained 517,891 events and 316,848 objects. Both approaches
produced the same 1,448,727 witnessed steps in the same order.

| Median time per process | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| Public `Object::links()` scan with adjacent deduplication | 2.862 ms | 2.865 ms | 2.871 ms |
| Prototype `Object::directly_follows()` over borrowed event keys | 1.873 ms | 1.879 ms | 1.855 ms |

The prototype's `examples/trace_scan.rs` ran single-threaded on arm64
with Rust 1.99.0 in release mode. Each process verified every triple,
warmed both scans for four rounds and alternated them for 40 timed
rounds. The measured fold consumed the count, an identity checksum and
the sum of elapsed microseconds. Import, verification and DFG aggregation
were outside the timed section. These figures apply to the two scan
implementations on an already-open log.

## Integration plan

1. Retain the current [rank propagation](../src/algebra/ranks.rs).
   A maximum rank can answer some existence questions. It cannot
   reconstruct all neighbours. Check the newer `Highest` execution form
   when moving query-specific dispatch.
2. Extract three-valued predicates and the schema adapter. Keep field
   resolution, row scopes and binding validation in Query.
3. Introduce cuts and ordered traces behind the iterator API. Compare
   state reads, trace scans and restricted steps against independent
   implementations before adding any directly-follows operation to Query.
4. Feed the induced masks to Filter. Measure sparse selections separately.
   The prototype scans each occurrence sort to compute counts and uses
   dense masks. Its trace benchmark gives no estimate of that cost.
5. Keep graph aggregation, visualization and queue inference in
   `oceldb-mining`. Revisit a generic timeline abstraction only when
   another ordered operation needs the same interface.
