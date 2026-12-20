# Query algebra

How many shipments involved an item in an order? How many ways can we
reach each shipment through the order's items? Both questions follow the
same relations and links. They differ in what counts as one result.

This is a **design note** for the [planned selections](api.md#selections-and-navigation)
and future graph queries. The current Rust API exposes iterators. Semirings
describe how to evaluate a query internally. Callers work with OCEL records
and ask for the result they need.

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

The internal [Rust model](../src/query/plan.rs) describes a query over a
single OCEL. A **role** is a variable ranging over events, objects, links
or relations. Two roles can refer to the same record, for example when
following a self-loop. The ordered tuple of visible roles is the result
key. Its order determines positions in the tuple. Row order is independent.

| Operator | Effect on matches | Effect on the key |
|---|---|---|
| `Scan` | Start with all events or all objects. | Introduce one role. |
| `Expand` | Follow one endpoint function or its preimage from a visible role. No match drops the row. | Append a fresh role. |
| `Filter` | Keep rows that satisfy a predicate. | Unchanged. |
| `Project` | Collapse rows with identical retained identities. | Keep the listed roles in order. |

For example, to find the items contained in each order, start at objects
of type `Order`, follow the preimage of `RelationSource`, filter those
occurrences by qualifier, and follow `RelationTarget`. The current key is
`(order, relation, item)`. Projecting to `(order, item)` merges parallel
relations. Projecting to `(item)` also merges items shared across orders.
The final `Output::Select` renders scalar columns once per retained key.
Selecting only the item ID from a pair still yields one row per pair.

An [existence predicate](../src/query/expr.rs) starts a branch with the
current row. It can compare a payment reached from the order with the
time of the shipment in that same row. Its local roles never appear in
the outer key. A projection within the branch applies per outer row.

The [structural check](../src/query/check.rs) verifies scopes, step
directions, properties and statically known scalar types without a log.
Known comparison operands must have the same type. Resolving names and
checking field types require a later catalogue pass. The model has no
executor yet.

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
[validation errors](api.md#execution-and-errors) even when a selection is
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
operation. The public selection API can keep its ordinary membership rules
and `count` semantics.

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
