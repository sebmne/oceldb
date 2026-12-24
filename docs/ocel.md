# An OCEL as an attributed C-set

This is the **design model** for oceldb. The [Rust store](../src/store/mod.rs)
represents the ten record sorts as memory-mapped columns.
[Implementation status](#implementation-status) describes their layout and limits.
The [Rust API contract](api.md) maps these rules to record access, queries
and sublog filters.

One schema describes many logs. Adding an activity such as `ship` adds an
element to a set and leaves the schema unchanged.

## Definition

An **oceldb log** is a finite attributed C-set with specified orders.
We write it as the tuple

$$
\mathcal L = (A,T,E,O,L,R,F_E,F_O,V,H,\Phi,\Delta,\prec)
$$

satisfying the equations and constraints below. The first ten components
are finite, separately typed sets of records. $\Phi$ is the family of
functions between these sets. $\Delta$ is the family of functions from
records to fixed data domains. The family $\prec$ gives the [orders](#order-and-equality)
used for iteration and ties. All functions in the table are total.
An optional value has an explicit representation for absence.

| Set | One element | Record functions $\Phi$ | Data functions $\Delta$ |
|---|---|---|---|
| $A$ | Activity declaration | — | $\mathsf{name}_A\colon A \to S$ |
| $T$ | Object type declaration | — | $\mathsf{name}_T\colon T \to S$ |
| $E$ | Event | $\mathsf{activity}\colon E \to A$ | $\mathsf{eid}\colon E \to S$, $\mathsf{time}\colon E \to I$ |
| $O$ | Object | $\mathsf{otype}\colon O \to T$ | $\mathsf{oid}\colon O \to S$ |
| $L$ | Event–object link occurrence | $\mathsf{event}\colon L \to E$, $\mathsf{object}\colon L \to O$ | $q_L\colon L \to U_Q^{\bot}$ |
| $R$ | Directed object–object relation occurrence | $\mathsf{source}\colon R \to O$, $\mathsf{target}\colon R \to O$ | $q_R\colon R \to U_Q^{\bot}$ |
| $F_E$ | Event field declaration | $\mathsf{owner}_E\colon F_E \to A$ | $\mathsf{fieldName}_E\colon F_E \to S$, $\mathsf{type}_E\colon F_E \to D$ |
| $F_O$ | Object field declaration | $\mathsf{owner}_O\colon F_O \to T$ | $\mathsf{fieldName}_O\colon F_O \to S$, $\mathsf{type}_O\colon F_O \to D$ |
| $V$ | Event field assignment | $\mathsf{forEvent}\colon V \to E$, $\mathsf{eventField}\colon V \to F_E$ | $\mathsf{value}_E\colon V \to W$ |
| $H$ | Object field assignment, including an initial value | $\mathsf{forObject}\colon H \to O$, $\mathsf{objectField}\colon H \to F_O$ | $\mathsf{at}\colon H \to I_{-}$, $\mathsf{value}_O\colon H \to W$ |

Here $S$ is the set of strings, $I$ is a totally ordered set of instants,
and $I_{-}$ adds a [time for initial values](#initial-values-and-history).
$D$ is the set of supported data types and $W$ the disjoint union of
their value domains.
For example, the integer 1 and the text `"1"` have distinct tags. The
qualifier domain $U_Q^{\bot}$ is defined below.

~~~text
                  activity        event           object        otype
         Activity ◀──────── Event ◀────── Link ─────────▶ Object ───────▶ OType
                                                            ▲  ▲
                                                     source │  │ target
                                                            │  │
                                                           Relation
~~~

For example, $\mathsf{event}\colon L\to E$ assigns exactly one event to each link.
The composite $\mathsf{activity}\circ \mathsf{event}\colon L\to A$ gives its activity. The two
arrows out of $R$ have the same codomain. Their names distinguish direction.
A shared event alone creates no object–object relation.

## Qualifiers

Let $U_Q$ be the domain of qualifier texts. Define $U_Q^{\bot}=U_Q\sqcup\{\bot\}$,
where $\bot$ means **absent**. The empty string is an ordinary text.
Both $q_L$ and $q_R$ take values in this same domain.

There is no independent qualifier declaration. The finite set of qualifiers
**used by this log** is

$$
Q_{\mathcal L} =
\bigl(\operatorname{im}(q_L) \cup \operatorname{im}(q_R)\bigr)
\setminus \{\bot\}.
$$

Thus both functions factor through $Q_{\mathcal L}\sqcup\{\bot\}$.
A log can store one dictionary of the present texts, shared by links and
relations. `Option<Key<Qualifier>>` encodes a reference into that dictionary
or absence. Equality of texts allows filtering across both kinds of
occurrence. Interpreting a label still requires the endpoints and direction.

**Why is this set derived?** An activity with no events may still declare
fields and must survive an import. A qualifier only enters the vocabulary
through an occurrence. If a new log omits every occurrence of a label,
its vocabulary omits that label too. A selection leaves the original log
and its vocabulary intact.
Making qualifiers independently declared records would change this rule.
A reverse index for a frequently queried qualifier is a storage choice.

## Equations and validity

Field assignments must agree with their owners. Each equality compares
two paths with the same source and target.

$$
\begin{aligned}
\mathsf{activity} \circ \mathsf{forEvent} &= \mathsf{owner}_E \circ \mathsf{eventField} && (V \to A) \\
\mathsf{otype} \circ \mathsf{forObject} &= \mathsf{owner}_O \circ \mathsf{objectField} && (H \to T)
\end{aligned}
$$

For example, assigning an `order.status` field to an `item` violates the
second equation even if both object types have a text field called `status`.

The following constraints are additional to the path equations.

1. **Identity.** Each of $\mathsf{eid},\mathsf{oid},\mathsf{name}_A,\mathsf{name}_T$ is injective separately.
   An event and an object may share the same external ID. A field name
   is unique within its owner and field kind. Declarations may be unused.
2. **Occurrences.** Each link or relation has its own identity. Two rows
   may agree on both endpoints and the qualifier. All referenced records
   must belong to this log.
3. **Values.** The tag of $\mathsf{value}_E(v)$ equals $\mathsf{type}_E(\mathsf{eventField}(v))$,
   and analogously for $\mathsf{value}_O$ and $\mathsf{type}_O$. There is at most one $v$
   per event and field. An unassigned field has no assignment row.

## Order and equality

The family $\prec$ supplies a strict total order **within each group**
in the table. An empty group or a singleton has a unique such order.
A rank is one way of storing an order. Its numeric value is private and
does not occur in $\Delta$.

| Ordered records | Group within which order matters | Meaning |
|---|---|---|
| Events | Same event time | Break ties by source order |
| Objects | Same object type | Source order |
| Links | Same event | Order recorded on that event |
| Relations | Same source object | Order recorded on that source |
| Object assignments | Same object, field and effective time | Last assignment wins at that instant |

The store keeps objects grouped by type, types in order of first mention,
so `ocel.objects()` yields all objects of the first type before any of the
next. Only the order within a type is part of the model.

Events are read by increasing time, breaking ties as above. Simultaneity
implies no causal order. An object's links are ordered by event, then by
position within that event.

**Incoming relations** at a target are ordered by source object in the
log's object order, then by position among that source's outgoing
relations. Equivalently, visit the sources in order, scan each outgoing
list and keep the occurrences pointing to the target. For example, if
object `b` precedes `a`, two relations from `b` to `x` precede one from
`a` to `x`, even when `a` sorts first by ID. Self-loops follow the same
rule. No extra incoming rank is needed.

`Object::relations` accepts `Direction::Incoming` or `Direction::Outgoing`.
A self-loop appears once in each direction. Two separately recorded
copies have different occurrence keys and both survive. Traversal always
preserves the recorded source and target.

**Equality.** Two logs are equal up to an order-preserving isomorphism.
Write $X_B$ for the rows of sort $B$ in a log $X$. For each sort
there must be a bijection $h_B:X_B\to X'_B$.
For every record arrow $f:B\to C$ and data attribute $d$ on $B$ these
bijections must satisfy

$$
h_C\circ f_X=f_{X'}\circ h_B,
\qquad d_X=d_{X'}\circ h_B.
$$

Within each group, $x\prec y$ must hold exactly when
$h_B(x)\prec' h_B(y)$. Renumbering the used ranks from $(2,7,9)$ to
$(0,1,2)$ preserves the log. Swapping two differently qualified links
of the same event changes it. Dropping an exact repeat also changes it,
since the occurrence sets must be in bijection. Equality of logs gives
no permission to use a private key from one instance in another.

## Initial values and history

Event times range over ordinary instants $I$. Only the effective times
of object assignments use the extension

$$
I_{-}=I\sqcup\{-\infty\},\qquad -\infty<t\quad(t\in I).
$$

An explicit initial value has $\mathsf{at}(h)=-\infty$. It is visible
before the first dated assignment. A missing assignment has no row.
An unknown time alone does not establish that a value is initial. The
sentinel is distinct from every representable timestamp, including
the Unix epoch and the smallest signed microsecond count.

To read an object's field at $t$, keep its assignments with
$\mathsf{at}(h)\leq t$. Choose the greatest effective time, then the
last assignment at that time under $\prec$. The same tie rule applies
to multiple initial rows. An empty candidate set means no known value.
If the input has conflicting values at one instant and no deterministic
tie order, the importer must resolve the conflict explicitly or reject it.

For example, with `open` at $-\infty$ and `paid` at 10, a read at 9
returns `open` and a read at 10 returns `paid`. Omitting the initial
assignment makes the read at 9 unknown.

## The underlying attributed C-set

Let $\mathcal C$ be the category generated by the ten record sorts and
the arrows in $\Phi$, modulo the two path equations. Its morphisms are
paths, including the empty path at each sort. The record part of a log
is a covariant functor

$$
X : \mathcal C \longrightarrow \mathbf{FinSet}.
$$

It assigns a finite set to each sort, a total function to each arrow,
identity functions to empty paths and function composition to concatenated
paths. Equations make the result independent of the chosen representative
of a path.

Adding the fixed data sorts as sinks and the arrows in $\Delta$ gives a schema
$\widehat{\mathcal C}$. The functor extends to
$\widehat X:\widehat{\mathcal C}\to\mathbf{Set}$ with fixed interpretations
of the data sorts. This is a finite **attributed C-set** in the sense of
[Patterson, Lynch and Fairbanks, Definition 6](https://arxiv.org/pdf/2106.04703v5#page=14).
Only the record sets must be finite. The local orders are additional
structure on this instance. Treating their numeric encodings as ordinary
data attributes would incorrectly make rank numbers part of equality.

## Filtering

A query must specify whether it selects records **in** a log or
restricts the log itself. The following operations define semantics
independently of how an engine stores or evaluates them.

### Selecting records

For a selection $S_B\subseteq X_B$ and a predicate $p$ on records of
sort $B$, a filter returns the selection

$$
\sigma_p(S_B)=\{x\in S_B\mid p(x)\}\subseteq X_B.
$$

The result keeps its original log. A reference reached through a
selection has the same neighbours as one obtained by ID. Membership
alone places no restriction on the other sorts.

### Restricting a log

A sublog $Y\hookrightarrow X$ is an **ordered subobject** of the
attributed C-set. It selects a subset $Y_B\subseteq X_B$ for each record
sort and is closed under every generating record arrow

$$
f_X(Y_B)\subseteq Y_C \qquad (f:B\to C).
$$

Functions and orders restrict to the surviving records. Gaps in ranks
can be compacted without changing the order. Data domains stay fixed.
Thus each retained link has both endpoints,
each assignment keeps its field, and the path equations still hold.
There is no requirement to keep all inverse images. Keeping an event
alone forces its activity, but forces no links.

**Restriction policy.** Give each sort an allowed subset $M_B$ of
$X_B$, using the whole set for an unspecified sort. Define
$\operatorname{restrict}_X(M)$ as the **greatest** sublog contained in
those subsets, ordered by inclusion on each sort. Equivalently,

$$
Y_B=\{x\in X_B\mid
  \text{for every record path }u:B\to C,\ X(u)(x)\in M_C\}.
$$

The identity path tests membership in $M_B$ itself. Following one arrow
and then any path is still a path, so the result is closed. Conversely,
every closed candidate inside $M$ must pass every path test. This proves
maximality. On this acyclic schema one can compute the result by processing
targets before their sources and discarding rows with excluded targets.

For allowed events $E'$ and objects $O'$ with other sorts unrestricted,
the resulting occurrence sets are

$$
\begin{aligned}
L' &= \{l\in L\mid \mathsf{event}(l)\in E',\ \mathsf{object}(l)\in O'\},\\
R' &= \{r\in R\mid \mathsf{source}(r)\in O',\ \mathsf{target}(r)\in O'\}.
\end{aligned}
$$

This restriction retains isolated events and objects, unused declarations,
and all assignments of retained owners. Restricting events by time therefore
leaves object histories intact. A history cutoff needs its own restriction
on $H$. Removing a history row can change an as-of answer. The derived
qualifier set is recomputed from the retained occurrences.

**Query law.** For allowed subsets fixed on the same input log,

$$
\operatorname{restrict}_X(M\cap P)
=\operatorname{restrict}_X(M)\cap\operatorname{restrict}_X(P).
$$

The intersections are taken sort by sort. Each path must pass both
tests. Thus fixed restrictions can be combined or reordered, with the
second allowed set intersected with the surviving records. This law does not
justify re-evaluating a predicate such as “has at least four links” after
other records have been removed.

### Filtering a log

A [`Filter`](api.md#building-a-sublog-filter) is a sequence of rules. Rule
$i$ consists of a sort $B_i$ and a predicate $p_i$. It is evaluated on the
sublog $Y^{i-1}$ that the rules before it have left, starting with
$Y^0=X$. A path in the predicate only follows links and relations of
$Y^{i-1}$. With $M^i_{B_i}=\sigma_{p_i}(Y^{i-1}_{B_i})$ and the other sorts
unrestricted,

$$
Y^i=\operatorname{restrict}_{Y^{i-1}}(M^i).
$$

A rule that removes records uses the complement of this selection, so
records with an unknown answer stay. After the last rule $n$, all isolated
records are removed.

$$
\begin{aligned}
E' &= \mathsf{event}[Y^n_L],\\
O' &= \mathsf{object}[Y^n_L]\cup\mathsf{source}[Y^n_R]\cup\mathsf{target}[Y^n_R].
\end{aligned}
$$

The links and relations of $Y^n$ keep both ends, so the result is a sublog.

## Reading a log

For $f\colon B\to C$, the fibre over $c$ is
$f^{-1}(\{c\})=\{b\in B\mid f(b)=c\}$. This set may be empty or have
many members. For example, `event.activity()` follows the activity
function and `activity.events()` enumerates its fibre. The schema
requires no inverse function.

For subsets $S\subseteq X_B$ and $T\subseteq X_C$, set operations
lift both directions.

$$
f[S]=\{f(b)\mid b\in S\},\qquad
f^{-1}[T]=\{b\in X_B\mid f(b)\in T\}.
$$

The image collects distinct targets. The preimage yields source keys on
demand. An indexed function visits disjoint fibres, so the size of a
preimage is a sum of fibre lengths, read without visiting the members. Each fibre retains source order.
The union of several fibres has no global order guarantee.

For example, the events reached from a set of objects $S$ form
$\mathsf{event}[\mathsf{object}^{-1}[S]]$. A qualifier filter must inspect
the links before projection.

The same operations navigate object relations.
For a set of objects $S$, the targets reached by outgoing relations form
$\mathsf{target}[\mathsf{source}^{-1}[S]]$. The sources reached by incoming
relations form $\mathsf{source}[\mathsf{target}^{-1}[S]]$.

The [query algebra](algebra.md) extends these operations to count the
ways of reaching each target and to keep results separate by starting
object. Set images give the Boolean case.

Consider two events `e1` and `e2` with activity `pick` at times 10 and 20.
Their activity keys coincide. Their timestamps are indexed by event.
Suppose `e2` has the following links and there are no other occurrences.

| Link | Event | Object | Qualifier |
|---|---|---|---|
| $l_1$ | e2 | i1 | `item` |
| $l_2$ | e2 | i1 | `item` |
| $l_3$ | e2 | i1 | `sample` |
| $l_4$ | e2 | i2 | absent |
| $l_5$ | e2 | i2 | `""` |

- $\mathsf{event}^{-1}(\{e_2\})$ contains five links.
- The image of this fibre under $\mathsf{object}$ contains two objects.
- $Q_{\mathcal L}$ contains three texts, `item`, `sample` and `""`.
- Mapping the links to endpoint–qualifier triples yields four distinct
  triples over the extended qualifier domain, including the absent value.

The [link tests](../tests/links.rs) check navigation in both directions
against the recorded occurrences.

Now keep only object `i1`. The two operations answer different questions.

| Operation | Links visible from `e2` | Other consequences |
|---|---|---|
| Select `i1`, then follow a link to `e2` | All five | The event still belongs to the original log. |
| Restrict the log to objects in `{i1}` | The first three | `i2` disappears, `e1` remains, and the empty qualifier string disappears from the vocabulary. |

The restricted log contains both `item` occurrences. Restricting the
object set further to the empty set leaves both events and no links.

This also gives a counterexample to reordering a context-dependent filter.
If we keep events with at least four links first, `e2` survives. Restricting
to `i1` then leaves it with three links. In the opposite order, evaluating
the same predicate on the restricted log removes `e2`. The rules of a filter
therefore apply in the order in which they are written.

## Relation to OCEL 2.0

[Berti et al., OCEL 2.0, Definition 2](https://arxiv.org/pdf/2403.01975v1#page=8)
defines a log using typed events and objects, partial attribute functions
and two sets of qualified triples. The correspondence below uses the
versioned 2.0 paper.

- The paper's event and object types correspond to $\mathsf{activity}$ and $\mathsf{otype}$
  followed by their declaration names. The sets $A$ and $T$ also accommodate
  unused declarations from an exchange file.
- When every qualifier is present, projecting $L$ and $R$ gives the
  following sets, identifying records by their external IDs.

$$
\begin{aligned}
\mathsf{E2O} &= \{(\mathsf{event}(l),q_L(l),\mathsf{object}(l)) \mid l\in L\} \\
\mathsf{O2O} &= \{(\mathsf{source}(r),q_R(r),\mathsf{target}(r)) \mid r\in R\}.
\end{aligned}
$$

- Projection forgets occurrence identity and order. Exact repeats collapse.
  Different qualifiers on the same pair survive. An absent qualifier is an
  oceldb extension. A strict exporter needs an explicit rule or must reject
  that occurrence. Silently using the empty string loses information.
- $F_E,F_O$ identify the declared attributes. $V$ defines a partial function
  on event–field pairs. $H$ gives a partial function on object–field–instant
  triples after resolving equal-time conflicts. The as-of read above is a
  separate derived operation.
- Our $-\infty$ represents the initial instant symbolized by 0 in the
  paper. An adapter translates the initial-value convention of its
  [exchange format](https://arxiv.org/pdf/2403.01975v1#page=20).
  It must distinguish that role from an ordinary dated assignment.

## Implementation status

A log is a directory of column files, mapped into memory when the log is
opened. [`src/store/mod.rs`](../src/store/mod.rs) lists all of them. The
elements of each set are numbered, and a function is a column with one entry
per element. Its fibres lie beside it, as offsets into a members column, or
as offsets alone where the set is already sorted by the function (events by
activity are not, links by event are). Text columns are offsets into one
byte file. IDs and names are found through a hash index.

The [algebra](../src/algebra/mod.rs) opens these files as the sets and
functions of this document. `log.events` is $E$ and `log.activity` is the
function $E \to A$. Each set has its own key type, `Key<E>`, `Key<O>`,
`Key<A>` and so on, so an event key cannot be used where an object key is
expected. The public handles in [`src/api/`](../src/api/mod.rs) hold such a
key and the log. They and the [engine](../src/engine/mod.rs) only use the
algebra. Nothing above it knows the files.

$V$ is stored in one value column per data type, with a slot for every
event and field declared on its activity, and a bitmap of the slots that
hold a value. $H$ is sorted by field, object and effective time, ties in
input order. An initial value has the smallest time, so the values of one
field of one object are a range, and reading at an instant finds the last
value in it that is not later. Per field the store picks a dense layout (one
range per object of the type) or a sparse one (a bitmap of the objects with
any assignment and ranges for those only), whichever is smaller. The
[history tests](../tests/history.rs) and [value tests](../tests/values.rs)
check both layouts.

The [builder](../src/builder.rs) passes its input to
[`src/store/build/`](../src/store/build/mod.rs), the only code that writes a
store. Records are first collected into sorters that move sorted runs to
disk past a memory limit, then every column is written front to back. First
mention assigns catalogue keys; a declaration can have neither fields nor
instances. Every name is resolved within the record's activity or object
type, enforcing both [path equations](#equations-and-validity), and values
are checked against the declared type. Ties are always broken by input
position, so the store does not depend on the memory limit.

A [`Filter`](api.md#building-a-sublog-filter) uses the builder to write
the remaining log. The [exchange adapters](import.md) read and
write OCEL 2.0 JSON, XML and SQLite files. XES support is import-only.
The [equality rule](#order-and-equality) describes the model. There is
no public operation for comparing two logs up to isomorphism.

Use [`OCEL::open`](../README.md#large-logs-and-persistent-stores) only
with complete, unmodified stores from a compatible writer. Opening a store
checks the manifest, column sizes and selected boundaries. Builds with
debug assertions also scan the contents to check indexes, ordering and values.
