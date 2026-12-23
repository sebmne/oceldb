# Query algebra

How many shipments involved an item in an order? How many ways can we
reach each shipment through the order's items? Both questions follow the
same relations and links. They differ in what counts as one result.

This design note covers [typed graph navigation](api.md#typed-graph-navigation)
and [sublog filters](api.md#building-a-sublog-filter). Both use the same
traversals. A query returns matching rows, while a sublog filter uses the
final event or object identities to restrict the log.

| Layer | Responsibility |
|---|---|
| [Attributed C-set](ocel.md#definition) | Define record identity, typed endpoints and the available occurrences. |
| Query | Choose the steps, predicates and identities to keep at each projection. |
| Semiring | Combine contributions that reach the same result. |
| Execution | Choose indexes, scan order and temporary storage. |

## What counts as one result?

In the [runnable example](api.md#counting-links-and-walks), two `contains`
relations lead from order `o1` to item `i1`. Three links connect `i1` to
shipment `e3`. Even identical rows have distinct occurrence identities.

| Question | Identity of one result | Count |
|---|---|---:|
| Which items does the order contain? | Object | 1 |
| Which links connect those items to shipments? | Link occurrence | 3 |
| Which shipments involved those items? | Event | 1 |
| How many ways lead from the order to the shipment? | Ordered pair of relation and link occurrences | 6 |

A **selection** counts its members. Projecting the two relations to their
targets yields one item. Following that item's links yields three links.
The projection discards how often the item was reached. Reading an event
still exposes its full context in the [original log](ocel.md#filtering).

A **walk** follows a sequence of occurrences and may reuse a record or
occurrence. Counting walks preserves the two ways to the item. Each can
continue through any of the three links, giving $2 \times 3 = 6$ walks.
Once the query has projected to distinct items, the item set alone cannot
recover this count.

The **result key** also matters. If two orders share a shipment, projecting
to events yields one event. Keeping `(order, event)` yields two pairs.
Both questions use Boolean membership. Keep the order until after any
predicate that needs it, such as a check of its status at shipment time.

## Logical plan

The internal [Rust model](../src/engine/query/logical/mod.rs) describes a query over a
single OCEL. A **role** is a variable ranging over events, objects, links
or relations. Two roles can refer to the same record, for example when
following a self-loop. A `Scan` binds the first role to each event or
each object. The rest of the plan consists of three operations.

| Operation | Effect on a match |
|---|---|
| `Navigate` | Follow an endpoint function, its preimage or a repeated object path. Bind a fresh role for each destination. |
| `Bind` | Name the current role and retain it in subsequent projections and the result. |
| `Filter` | Keep the match if the predicate is true. Its bindings stay unchanged. |

Each navigation records how it changes the bindings. For example, an
order can reach an item through two parallel `contains` relations.

| Retention | After `relations(Outgoing)` | After `targets()` |
|---|---|---|
| `Replace` in a traversal | Two distinct relation occurrences | One item |
| `Extend` in a relative path | Two `(order, relation)` matches | Two `(order, relation, item)` matches |

`Replace` combines expansion and projection onto the retained roles
and the destination. The first encounter of each tuple determines its
position in the result. `Extend` keeps the earlier bindings available
to later predicates.
For example, a payment reached through an order can be compared with the
shipment time that started the path. An [existence predicate](../src/engine/query/logical/expr.rs)
needs just one such match. Its local roles go out of scope when it returns.

The [structural check](../src/engine/query/logical/check.rs) verifies scopes, step
directions, properties and scalar types without reading the OCEL. Each
role has its own slot. Checking a branch temporarily adds its local roles
to the surrounding scope. Sibling branches cannot read them.

### Attribute expressions

An [attribute filter](api.md#attribute-filters) reads a scalar without
changing the result key. An event field reads from the current event.
An object field also requires an instant, either a literal timestamp
or the time of a visible event role. The same scope check applies to
that event as to any other reference in a correlated predicate.

The [planner](../src/engine/query/planner/field.rs) resolves each selector once
per run. For events it constructs a partial map from activities to event
fields. For objects it maps object types to object fields. A bare name
requires one common data type across its declarations. A typed selector
restricts the map to declarations of the requested type. Resolving both
maps independently of the scan preserves errors under filter reordering.

The [executor](../src/engine/query/execute/operand.rs) first looks up the
declaration, then reads the value by the record's rank within its owner.
An absent declaration makes the predicate unknown. An unset declared
field makes comparisons unknown and `is_null()` true.

### Retained roles

With [`bind()`](api.md#retaining-roles-with-bind), let $B$ be the ordered
tuple of retained roles and $x$ the current role. Following a step to $y$
projects the expanded matches onto $(B, y)$ with distinct tuple semantics.
Binding $x$ before the step changes that key to $(B, x, y)$. For example,
keeping the order and item merges parallel relations between the same
two records while distinguishing orders that share an item. Binding the
relation itself preserves each occurrence.

The [public API](../src/engine/query/api/mod.rs) builds scalar expressions
from local variables and typed names. The structural check adds each
binding to a symbol table as it visits the plan. A filter may read only
names already present, including in its nested paths. The planner uses
the validated table to replace these names with numeric role slots.
Execution reads the same slots for scalar expressions and Arrow output.
Binding the final role names its columns without duplicating them.

[Included attributes](api.md#including-attributes-in-arrow-results) are
functions of the retained tuple. An object state can depend on both the
object and a bound event's time. Adding a field to a binding preserves
the tuple key, row count and encounter order. The planner resolves
fields against the same catalogue as filters. The batch writer reads
the requested values only when emitting a completed match.

### Planning and executing a traversal

Each execution asks the [planner](../src/engine/query/planner/mod.rs)
to prepare the logical plan for the borrowed OCEL. The planner checks
every branch, resolves names, chooses the starting index and rewrites
the program. The resulting [execution plan](../src/engine/query/physical.rs)
borrows the snapshot and the query literals. It describes the root scan,
the instructions, the final traversal role and the Arrow output roles.

The [executor](../src/engine/query/execute/mod.rs) opens a fresh root iterator
per run. When there are remaining instructions, a
[cursor](../src/engine/query/execute/cursor.rs)
holds the role bindings and an iterator for each open fibre. An
existential branch can read outer roles and stop at its first complete
match. It leaves the outer iterators in place.

`collect()` writes all matches directly into a single [Arrow batch](api.md#collecting-an-arrow-batch).
The [batch iterator](api.md#streaming-arrow-batches) owns the prepared plan
and keeps its root iterator and cursor between calls to `next()`. Only the
Arrow builders start fresh for each batch. When a batch fills in the middle
of a fibre, the cursor resumes with the next edge. It advances to a new
root only after exhausting all open fibres.

For [filter masks](../src/engine/filter/README.md#internal-masks), the
executor can also [stream internal keys](../src/engine/query/execute/keys.rs)
of the final event or object. Each match yields one key in encounter
order. For example, `events().bind("message").objects_via("TO")` can
yield a recipient once per message. The mask keeps that recipient once
across all messages. The planner still validates bindings and included
fields, but the executor builds no Arrow columns.

Occurrences reached from distinct records through one endpoint belong
to disjoint fibres. Endpoint projections and repeated object paths can
reach the same destination twice. The planner assigns each projection
that needs deduplication across inputs a slot. The cursor keeps a separate [membership set](../src/engine/query/execute/seen.rs)
per slot. On the main traversal, sets before the first binding span the
entire run.

The depth-first cursor completes one retained tuple before visiting the
next. Within a fixed tuple, testing membership of $y$ suffices to decide
membership of $(B, y)$. Each `Begin` instruction resets the sets for the
steps up to and including the projection that produces the next bound
role. Sets for earlier steps survive backtracking within their tuple.
Batch boundaries leave all sets intact. A new run starts with empty sets.

The [adaptive key set](../src/engine/key_set.rs) stores up to seven
distinct positions inline. From the eighth
position on, it uses a sparse hash set until it reaches the bitmap
threshold. For $N$ possible destinations, the switch happens at
$\max(8, \lceil N / 1024 \rceil)$ distinct positions. Small domains
therefore go straight from inline storage to a bitmap. The bitmap uses
one bit per possible destination. During conversion, the old hash set
and the new bitmap briefly coexist.

Each change of representation copies the positions already reached.
Duplicates never advance the threshold. The cursor emits a record on
its first successful insertion, so hash table order cannot affect results.

### Intermediate projections in relative paths

A relative path runs once per outer match in a predicate or once per
expanded object in a breadth-first search. During that evaluation, the
input and all enclosing bindings are fixed. In `o.targets().targets()`,
parallel relations to the same middle object need only one scan of its
outgoing relations. This applies both to `o.targets().targets().exactly(1)`
and to the step in `reachable(1, |o| o.targets().targets())`.

The [planner](../src/engine/query/planner/projection.rs) skips a repeated endpoint
only when the rest of the path is independent of every earlier local role.
A filter comparing the two relations' qualifiers still needs both witnesses.
Validation tracks these reads even in nested predicates and attribute time
expressions.

In a single fibre, an object's links are [ordered by event and its incoming
relations by source](ocel.md#order-and-equality). For these first-hop
projections the cursor only compares adjacent endpoints. Other eligible
projections use a membership set. Both reset for each new evaluation,
including after an early exit, and survive batch boundaries. The predicate
or search handles the final destination after all filters have run.

### Bounded reachability

For a fixed retained tuple, let $R$ be the Boolean relation defined by one
object-to-object path. [`reachable(n, step)`](api.md#bounded-reachability)
computes $R \cup R^2 \cup \cdots \cup R^n$. The union is empty at $n=0$.
There is no identity term. A positive-length cycle can reach its start.

The [planner](../src/engine/query/planner/reach.rs) validates the whole path and
resolves the output schema even when the depth is zero. At depth zero the
main traversal opens an empty iterator. Inside a predicate, the count is
zero for that relative path alone.

At depth one the planner inserts the prepared step into the surrounding
path. A single hop uses the same fibre and endpoint instructions as direct
navigation. For a composite step, the input stays available to correlated
filters and the result is projected only after the step succeeds. Each
relative invocation starts with a fresh projection. The main traversal
shares its projection across starts with the same retained tuple.

For larger depths the [breadth-first search](../src/engine/query/execute/reach.rs)
runs the same prepared path from each object. It starts directly at the origin. A FIFO
queue holds only object keys that still have a step left. A counter tracks
how many inputs remain in the current layer, so a batch boundary can fall
anywhere within a layer. Each cursor can reuse one finished search and
up to 16 KiB of queue storage, including after a predicate stops early.

A bound start, a direct object ID lookup, or a relative path uses a local
visited set. The first visit gives the shortest positive distance. The
origin can appear in the output, but it never needs to be queued again.

When several starts contribute to one projection, the cursor keeps two
independent facts per retained tuple. Output membership decides which
objects to emit. The smallest scheduled expansion depth decides which
objects to queue. An expansion at depth $d$ covers all continuations
available at depth $d' \ge d$. A later, shorter route may expose more
descendants, even when the object itself was already emitted.

A start enters the depth table only when it first queues a destination.
Isolated starts therefore consume no table entries. The table begins as
a sparse map. The [depth table](../src/engine/query/execute/expansions.rs)
switches to an array when the array would cost at most 16 bytes per
tracked key. A depth limit up to 255 needs one byte per object because
only smaller depths can be expanded. Larger limits use four bytes per
object. Both representations coexist briefly during conversion. Changing
the retained tuple resets both the depth table and the output membership set.

### Choosing the starting point

The [scan planner](../src/engine/query/planner/scan.rs) prefers a single ID
lookup, then a list of literal IDs, then an activity or object type index.
A positive ID list on the starting role can supply the scan. The planner
visits its distinct keys in store order. An explicit `or` chain of ID
equalities on that role also qualifies. After a navigation step the
cursor keeps encounter order, which can differ from key order.

The [ID planner](../src/engine/query/planner/ids.rs) resolves each
`IdIn` predicate once per execution using the referenced role's event
or object index. Unknown IDs contribute no keys. Unless the list supplies
the scan, the cursor checks the current key against the same immutable
[set](../src/engine/key_set.rs) for every match, including every input
of a relative path and every depth of a repeated step. Negation changes
the expected truth value without constructing a complement. A list that
reads a binding or attribute keeps its individual comparisons.

Events are ordered by time both globally and within each activity. The
planner records literal time bounds on the root event. When opening the
[scan](../src/engine/query/execute/scan.rs), the executor cuts the ordered
sequence by binary search. Splitting before or after all events at the
bound handles ties without adding a microsecond to a timestamp. A
comparison between two roles stays in the cursor.

At a filter boundary, `a AND b` keeps exactly the rows that survive both
filters in sequence. This exposes indexable conditions inside a conjunction.
Conditions inside a disjunction, negation or nested path retain their scope.
All branches are bound before a lookup can return an empty result.

The first single-ID equality on the main path can also change the
direction of the search. Consider `events().links().objects()` followed by
`filter(|o| o.id().eq("o1"))`. Only one object can survive. Look up `o1`
and check whether it has a link to a qualifying event. Each reversed
step keeps its original endpoint function, occurrence filters and role
bindings. The remaining traversal sees the same empty or singleton input,
so both membership and first-encounter order are preserved. Reversing
an unrestricted path could change that order.

The prefix can end at a named destination. Both
`targets().bind("item").filter(|o| o.id().eq("i1"))` and the same steps
with the filter first permit a point lookup. A binding before that
destination must survive, since one item can belong to many orders.
The rewrite also requires the destination to be the current role at
the ID filter. A filter on an earlier role after another navigation
step stays in the cursor. The planner also leaves prefixes containing
a repeated path in their original direction.

### Boolean filters

The [logical predicate](../src/engine/query/logical/expr.rs) stores tests and operators
in a flat sequence, with each operator before its operands. For example,
`a.or(b.and(!c))` becomes `OR a AND b NOT c`. Each binary operator records
the number of tests in its left operand. This locates the first test on
the right without walking the subtree.

The [planner](../src/engine/query/planner/predicate.rs) uses an explicit stack
to turn each compound filter into a list of decisions. In the example,
if `a` is true the row survives immediately. Otherwise `b` must be true
and `c` must be false. The [cursor](../src/engine/query/execute/predicate.rs)
follows these decisions in order, skipping tests when the outcome is known.

Each decision asks for a particular truth value. An unknown comparison
satisfies neither a request for true nor a request for false. Negation
changes the requested value. For example, `!(a.and(b))` keeps a row
when at least one operand is false, even if the other is unknown.

Only a relative path starts a nested traversal. The builder tracks
the maximum nesting depth and stops retaining deeper branches after 64
levels so cloning and dropping an invalid query are also bounded. Validation
reports the error before the planner can execute any part of the query.

### Counting distinct destinations

For each outer match $b$, let $P(b)$ be the set of complete extensions
that satisfy every filter on the relative path. Let $r$ be its final role.
The [cardinality predicate](api.md#cardinality-filters) tests

$$
m \leq \left|\{x(r) \mid x \in P(b)\}\right| \leq M.
$$

A repeated walk to one occurrence contributes one key. Parallel links
and relations have different keys. Projecting to their common endpoint
can therefore change the count.

The [planner](../src/engine/query/planner/projection.rs) counts complete matches
directly when their final records are unique. A single breadth-first
search already visits each destination once. Filters preserve uniqueness,
as does opening disjoint fibres from distinct inputs. An
[intermediate projection](#intermediate-projections-in-relative-paths)
can restore uniqueness after several edges reach the same endpoint.

In `o.targets().reachable(2, |x| x.targets()).exactly(3)`, several
searches may reach the same object. When duplicates remain possible,
the counter keeps a local membership set keyed by the final role.
Only matches that pass all filters enter that set.

For a lower bound alone, traversal can stop at the required count. For a
finite upper bound, the first distinct key above it rejects the match.
The planner checks every path before simplifying vacuous bounds. A single
unfiltered incident step uses the length of the fibre. A qualifier filter
can count matching occurrence keys directly without a set.

### Looking for a witness

An equality or missing-value test on the current occurrence can run while
visiting its fibre. A missing qualifier and an unknown lookup text remain
distinct. The latter cannot match any occurrence. The shortcut applies
only to a positive filter on that edge. A negated comparison still uses
three-valued logic.

Every link and relation has both endpoints. Following one as the last
step of an existential path therefore leaves the truth value unchanged.
For a single incident-edge test, the store can answer from the fibre
length or the occurrence keys and their qualifiers alone. More complex
paths use the cursor and can refer to outer bindings as before.

### Convenience methods

Prefer composing existing operations when adding a query method. The
builder should produce the same plan as the explicit expression, with
the same result key, scope and validation rules. Add a plan operator
when the existing ones cannot express the semantics or would hide
information needed for efficient execution.

For example, [scalar filters](api.md#scalar-filters) use just `Eq`, `Lt`
and `Le` internally. The builder translates `a.gt(b)` to `Lt(b, a)` and
`a.ge(b)` to `Le(b, a)`. Each produces a single comparison. A time window
such as `time.ge(start).and(time.lt(end))` therefore has the form
`start <= time AND time < end`. A planner looking for time bounds must
recognize the timestamp on either side of the comparison.

## One traversal step

Write $B$ and $C$ for two record sets in one OCEL. A step uses an
occurrence set $M$ and two endpoint functions, forming a span

$$
B \xleftarrow{f} M \xrightarrow{g} C.
$$

| Step | $M$ | Start $f$ | End $g$ |
|---|---|---|---|
| Object to event | Links $L$ | `object` | `event` |
| Event to object | Links $L$ | `event` | `object` |
| Outgoing object relation | Relations $R$ | `source` | `target` |
| Incoming object relation | Relations $R$ | `target` | `source` |

For a selection $S \subseteq B$ and matching occurrences $P \subseteq M$,
the [image and preimage](ocel.md#reading-a-log) give the target selection

$$
g\bigl[f^{-1}[S] \cap P\bigr].
$$

For example, a `contains` filter tests the relation before projection.
Reversing the traversal exchanges the roles of $f$ and $g$ while preserving
each relation's recorded source and target.

To generalize the step, assign each input record a weight $x(b)$ and each
occurrence a weight $w(m)$ in a semiring $K$. For every target $c$ compute

$$
y(c) = \bigoplus_{m \in P \cap g^{-1}[\{c\}]}
       x(f(m)) \otimes w(m).
$$

In relational terms, join the input to matching occurrences on $f$ and
group by $g$. In graph terms, send each contribution along an edge and
combine contributions at its destination. For a report per starting object
$r$, use $x(r,b)$ and $y(r,c)$ throughout. The executor can process one
starting object at a time.

## Combining contributions

In a semiring $(K,\oplus,\otimes,0,1)$, addition combines alternatives
and multiplication extends a walk. Addition is associative and commutative
with identity $0$. Multiplication is associative with identity $1$,
distributes over addition on both sides and has $0$ as an absorbing element.
An empty sum is $0$. Initialize selected records with $1$ and all others
with $0$. These symbols denote the identities in the chosen semiring.
For example, min-plus starts selected records at zero cost and all
others at infinite cost.

| Interpretation | Alternatives $\oplus$ | Composition $\otimes$ | Question |
|---|---|---|---|
| Boolean | OR | AND | Does a matching walk exist? |
| Natural numbers | Sum | Product | How many walks match the step sequence? |
| Counts capped at $k \ge 1$ | Sum capped at $k$ | Product capped at $k$ | Are there at least $k$ matching walks? |
| Provenance polynomials | Polynomial sum | Polynomial product | Which occurrences contribute together? |
| Min-plus | Minimum | Sum | What is the least total cost given additive edge costs? |

The Boolean case recovers the target selection above. For natural numbers,
give each matching occurrence weight one. Two matching relations contribute
$1+1=2$ at the item, and the three links contribute $2+2+2=6$ at the
shipment. Testing a natural count for positivity gives the Boolean answer.
Capping the count at three answers “at least three walks?” exactly. To ask
about three **distinct shipments**, project to events before counting.

This use of annotations follows the positive relational algebra of
[Green, Karvounarakis and Tannen](https://www.cs.ucdavis.edu/~green/papers/pods07.pdf).
The first two interpretations cover ordinary navigation and fixed-length
walk counts. The others illustrate possible extensions.

## Rules for filters

These rules apply to pure predicates on the same immutable log. Preserve
[validation errors](api.md#query-validation) even when a selection is
empty or a search can stop at its first match.

- **Move an endpoint predicate across a projection** by testing it on the
  corresponding endpoint of each occurrence. A qualifier instead belongs
  to the occurrence and must be tested while that occurrence is available.
- **Keep conditions on the same occurrence together.** A shipment can have
  a `main` link to an order and a `sample` link to an item. Two independent
  existence tests find a `main` link and an item. No single link satisfies
  both conditions.
- **Split a disjunction for existence.** A link satisfying either predicate
  suffices. Adding the two match counts would count a link satisfying both
  predicates twice.
- **Preserve the scope of negation.** An event with no links satisfies
  “no link matches” and fails “some link does not match”.
- **Combine partial results only at the retained key.** Distributivity
  permits grouping prefixes before extending them when every prefix in a
  group admits the same continuations with the same weights. For existence,
  one match suffices. For walk counts, retain the sum of the contributions.

Set difference and negation need a specified universe. Distinct projection
from counts needs a membership test. These operations have explicit
semantics beyond the two semiring operations, as illustrated by
[Chu et al.](https://homes.cs.washington.edu/~suciu/u-semirings-arxiv.pdf).

## Where OCEL semantics matter

**State and order.** Use the [as-of rule](ocel.md#initial-values-and-history)
to read `order.value_at("status", shipment.time())`, then test the result.
For directly-follows, first establish a timeline of distinct events per
object in [event order](ocel.md#order-and-equality). Removing `B` from the
timeline `A, B, C` before finding neighbours creates `A → C`. Removing pairs
involving `B` afterwards leaves no pairs. Once the pairs are defined, they
can be counted.

**Cycles.** For a fixed object relation step, let $D_{ij}$ be the sum of
the weights of matching relations from $i$ to $j$. The entry $(i,j)$ of
$D^n$ summarizes walks of exactly $n$ steps in the chosen semiring.
An object with two self-loops `a` and `b` has four two-step
walks, `aa`, `ab`, `ba` and `bb`. It has infinitely many walks of arbitrary
length. Boolean reachability can stop when no new objects are reached.
For results per starting object, track visited pairs of start and target.
Counting simple paths requires knowing which objects each path has visited.
Even the fixed-length count $2^{64}$ at 64 steps exceeds `u64`. An exact
count must report overflow if the result cannot be represented.

**Explanations.** Commutative provenance gives $a^2 + 2ab + b^2$ for the
two-loop example. It preserves the multiplicity but combines `ab` and `ba`.
Showing an ordered walk requires additional information, such as predecessor
links for each step.

## Implementation guidance

Use the existing [typed reads](../src/store/read.rs) to visit occurrences.
For an existence test, stop at the first qualifying record. For Boolean
membership and natural counts, each individual occurrence has unit weight.
Since $x \otimes 1 = x$, the inner loop only needs to accumulate contributions
at the destination. An associative, commutative operation with an identity
is enough here. This is a **commutative monoid**.

If a later plan groups parallel edges first, it must multiply the incoming
count by the group's multiplicity. Weighted edges also need multiplication.
Introduce a private semiring abstraction when such plans need to share that
operation. The public [cardinality predicates](api.md#cardinality-filters)
still count distinct records at the end of a path.

Choose temporary storage according to the query. A sparse map holds only
reached keys. A dense buffer uses one slot per possible target and can be
reused across starting objects by resetting only the touched slots. Neither
plan requires a materialized adjacency matrix.

### Why the choice of storage stays private

A prototype on the Enron OCEL followed `FROM` links from senders to mail
events and `TO` links to recipients. The same traversal yielded 25,209
distinct recipients, 102,301 distinct sender–recipient pairs and 683,900
pairs of link occurrences. Only the last count distinguishes walks between
the same endpoints.

An event scan that combined all senders counted walks per recipient in
9.01 ms with a direct loop and 8.64 ms with a local generic semiring
implementation. Both used checked `u64` arithmetic and a dense vector.
These medians over 45 samples were close on this workload.

For counts per sender and recipient, the prototype compared a new
`BTreeMap` per sender with one dense counter buffer per query. It checked
that both produced the same counts for every pair.

| Starting objects | Sparse map | Reused dense buffer |
|---|---:|---:|
| Eight senders sampled across the range of `FROM` counts | 1.36 µs | 18.13 µs |
| All 19,597 senders | 25.13 ms | 14.68 ms |

These are local medians over 36 samples with a warm store at `172a18b`
(Rust 1.99.0, release, macOS arm64). Timings include buffer allocation
and exclude import and sender selection. The dense buffer pays its setup
cost once across many senders. The measurements illustrate the trade-off
for this workload. They give no general threshold for switching plans.
