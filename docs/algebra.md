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

The internal [Rust model](../src/engine/logical/mod.rs) describes a query over a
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
and the destination. `Extend` keeps the earlier bindings available
to later predicates.
For example, a payment reached through an order can be compared with the
shipment time that started the path. An [existence predicate](../src/engine/logical/expr.rs)
needs just one such match. Its local roles go out of scope when it returns.

The [structural check](../src/engine/logical/check.rs) verifies scopes, step
directions, properties and scalar types without reading the OCEL. Each
role has its own slot. Checking a branch temporarily adds its local roles
to the surrounding scope. Sibling branches cannot read them.

### Attribute expressions

An [attribute filter](api.md#attribute-filters) reads a scalar without
changing the result key. An event field reads from the current event.
An object field also requires an instant, either a literal timestamp
or the time of a visible event role. The same scope check applies to
that event as to any other reference in a correlated predicate.

The [planner](../src/engine/planner/names.rs) resolves each selector once
per run. For events it constructs a partial map from activities to event
fields. For objects it maps object types to object fields. A bare name
requires one common data type across its declarations. A typed selector
restricts the map to declarations of the requested type. Resolving both
maps independently of the scan preserves errors under filter reordering.

The [executor](../src/engine/condition.rs) first looks up the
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

The [public API](../src/query/mod.rs) builds scalar expressions
from local variables and typed names. The structural check adds each
binding to a symbol table as it visits the plan. A filter may read only
names already present, including in its nested paths. The planner uses
the validated table to replace these names with numeric role slots.
Execution reads the same slots for scalar expressions and Arrow output.
Binding the final role names its columns without duplicating them.

[Included attributes](api.md#including-attributes-in-arrow-results) are
functions of the retained tuple. An object state can depend on both the
object and a bound event's time. Adding a field to a binding preserves
the tuple key and row count. The planner resolves
fields against the same catalogue as filters. The [output](../src/query/run/output.rs)
reads the requested values only for completed matches.

### From a plan to operations

Every query reduces to four [operations](../src/engine/ops/mod.rs). Each
of them takes a set of records of one sort.

| Operation | Result |
|---|---|
| `select` | The members of the set that pass a test |
| `step` | The records at the far end of the edges that leave the set |
| `repeat` | Everything a step reaches within a number of rounds |
| `pairs` | The results of the same steps for each member on its own |

The [planner](../src/engine/planner/mod.rs) checks every branch of the
logical plan, looks up all names and turns each base method into one
operation. The resulting [program](../src/engine/program.rs) borrows the
snapshot and the literals of the query. The
[optimizer](../src/engine/optimizer/mod.rs) rewrites it without changing
the rows, and the [executor](../src/engine/executor.rs) calls the
operations in order.

A step replaces the current set by its result. This forgets which start
led to which record. The planner therefore inserts `pairs` before a step
that leaves a role someone still needs. This can be a later filter that
compares two records, or the output if the role is bound. From there on
the executor handles each record of that role on its own. All other
queries work on whole sets, so distinct results need no extra step.

The [output](../src/query/run/output.rs) receives one list of positions per
output role and reads one Arrow column at a time. `collect()` does this
once for all rows. The batch iterator
owns the program and asks for up to 4,096 rows per batch. A
[sublog filter](../src/filter/README.md) only needs the final set and
builds no Arrow columns.

### Paths in filters

An existence test asks which members of a set lead to at least one
record. The executor follows the path from all of them at once and keeps
the set found at each role. It then takes the same steps backwards, each
time within the set found on the way there. The members it returns to are
the answer. This works as long as each filter on the path reads a single
role. If a filter compares two roles of the path, the executor tests the
remaining steps for each record on its own.

For each outer match $b$, let $P(b)$ be the set of complete extensions
that satisfy every filter on the relative path. Let $r$ be its final role.
The [cardinality predicate](api.md#cardinality-filters) tests

$$
m \leq \left|\{x(r) \mid x \in P(b)\}\right| \leq M.
$$

The executor runs the path once for each member and counts the resulting
set. Parallel links and relations have different keys. Projecting to
their common endpoint can therefore change the count.

### Bounded reachability

For a fixed retained tuple, let $R$ be the Boolean relation defined by one
object-to-object path. [`reachable(n, step)`](api.md#bounded-reachability)
computes $R \cup R^2 \cup \cdots \cup R^n$. The union is empty at $n=0$.
There is no identity term. A positive-length cycle can reach its start.

A step distributes over unions. [`repeat`](../src/engine/ops/repeat.rs)
therefore expands each object only in the round that reaches it first and
stops when a round finds nothing new. The planner validates the whole path
even at depth zero.

The objects already reached live in an
[adaptive key set](../src/engine/ops/key_set.rs). It stores up to seven
distinct positions inline. From the eighth position on, it uses a sparse
hash set until it reaches the bitmap threshold. For $N$ possible
destinations, the switch happens at $\max(8, \lceil N / 1024 \rceil)$
distinct positions. The bitmap uses one bit per possible destination.

### Choosing the starting point

A program starts with all events or all objects. The first
[optimizer rule](../src/engine/optimizer/index.rs) replaces this set by
one that the store already knows. It uses the leading filters on an ID,
a list of IDs, an activity, an object type or a time window. An `or` of
such conditions also qualifies. Unknown IDs contribute no records.

Events are ordered by time both globally and within each activity. A
binary search cuts this sequence at every literal time bound. Splitting
before or after all events at the bound handles ties without adding a
microsecond to a timestamp. A comparison between two roles stays a filter.

At a filter boundary, `a AND b` keeps exactly the rows that survive both
filters in sequence. This exposes indexable conditions inside a conjunction.
Conditions inside a negation or a nested path retain their scope. All names
are resolved before a lookup can return an empty result.

### Boolean filters

The [logical predicate](../src/engine/logical/expr.rs) stores tests and operators
in a flat sequence, with each operator before its operands. For example,
`a.or(b.and(!c))` becomes `OR a AND b NOT c`. Each binary operator records
the number of tests in its left operand. This locates the first test on
the right without walking the subtree.

The planner turns each compound filter into a [list of
decisions](../src/engine/branch.rs). In the example, if `a` is true the
record survives immediately. Otherwise `b` must be true and `c` must be
false. The executor follows these decisions in order and skips tests when
the outcome is known. If a test needs a path, the whole set moves through
the decisions together.

Each decision asks for a particular truth value. An unknown comparison
satisfies neither a request for true nor a request for false. Negation
changes the requested value. For example, `!(a.and(b))` keeps a record
when at least one operand is false, even if the other is unknown.

Only a relative path nests one program in another. The builder tracks
the maximum nesting depth and stops retaining deeper branches after 64
levels so cloning and dropping an invalid query are also bounded. Validation
reports the error before any part of the query runs.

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

Use the [fibres of the log](../src/algebra/log.rs) to visit occurrences.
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
