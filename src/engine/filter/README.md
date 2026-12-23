# Filter semantics

The [sublog definition](../../../docs/ocel.md#restricting-a-log) specifies
the restriction policy. [`Filter`](mod.rs) builds a plan. Its `build()`
method evaluates the plan into masks and [copies the retained records](materialize.rs)
into an independent temporary store through `OCELBuilder`.

## What survives a filter?

Consider a shipment `s` linked to an order `o` and an item `i`. A payment
`p` links only to `o`. The order has a `contains` relation to `i`. A second
item `j` is isolated. Suppose we start from shipment events.

| Policy | Events | Objects | Links | Relations |
| --- | --- | --- | --- | --- |
| Restrict events | s | o, i, j | s–o, s–i | o → i |
| Restrict events and keep only their direct participants | s | o, i | s–o, s–i | o → i |
| Keep the entire connected component of s | s, p | o, i | s–o, s–i, p–o | o → i |

The last policy follows links and relations in both directions. It can
bring a payment back into a shipment analysis. The second policy drops
the isolated item. Both are useful explicit selections. The first is
the default when only events are constrained.

## What the C-set requires

A sublog is closed under the record arrows of the schema. Each retained
link needs its event and object. Each relation needs both objects. Each
assignment needs its owner and field. An event needs its activity, and
an object needs its type. None of these arrows requires an inverse image.
An event can have zero links.

Two different questions follow from the direction of these arrows.

- **Required records.** The smallest sublog containing a shipment must
  contain its activity. The shipment alone forces no links, participants
  or attribute assignments. This is a poor default for preserving context.
- **Allowed records.** The largest sublog within a set of allowed records
  keeps every occurrence whose dependencies survive. This is the
  restriction operation chosen for oceldb. An unspecified sort allows
  every original record of that sort.

The schema is acyclic even when the object graph contains cycles.
Checking dependencies from declarations to owners to dependent rows
is sufficient. Restriction requires no search for connected components.

## Building a filter

`Filter::new(&ocel)` borrows the same immutable input as
[`Query::new(&ocel)`](../../../docs/api.md#typed-graph-navigation).
Each `keep` receives a query on that input. The final traversal type
determines which sort to restrict. Earlier steps only establish which
records match. The traversal must end at events or objects.

```rust
// Keep every object, including objects with no shipment.
let shipments = Filter::new(&ocel)
    .keep(|q| q.events().with_activity("ship"))
    .build()?;

// Keep only shipment events and their direct participants.
let participants = Filter::new(&ocel)
    .keep(|q| q.events().with_activity("ship"))
    .keep(|q| q.events().with_activity("ship").objects())
    .build()?;
```

In the second example, removing the first `keep` would retain the payment
event too. The path ending in `objects()` restricts only objects.
Similarly, `objects_via("item")` selects objects reached through matching
links. Every other link between surviving endpoints still survives.
Restricting link occurrences by qualifier would require an explicit link
restriction.

## Composition

1. Evaluate all clauses against the original OCEL. Each yields a set of
   record identities. Repeated matches do not create copies.
2. Intersect sets for the same sort. For alternatives within one sort,
   use a single query such as `with_activities(["pay", "ship"])`.
3. Apply the greatest-sublog restriction once. With no clauses the result
   is equivalent to the input. An empty event selection leaves the objects
   and their relations intact.

For example, `s` originally has two links. Keep events with at least two
links and keep only objects of type `item`. In either clause order, `s`
survives with one link. To count links **after** removing orders, build
the restricted OCEL first and start another filter on it. That second
filter drops `s`. Reordering fixed selections is safe. Re-evaluating a
predicate on a different OCEL can change its answer.

## Internal masks

[`Masks`](mask.rs) pairs a `Mask<E>` with a `Mask<O>`. Both start unrestricted.
Each [mask](mask.rs) stores the size of its original key space and an
optional [adaptive key set](../key_set.rs). An absent set allows every
key. A present, empty set allows none.

Each restriction consumes the [executor's key stream](../query/execute/keys.rs)
directly. The traversal checks that it shares the mask's input snapshot
before planning. Clones share a snapshot. Opening the same store again
creates a different snapshot. A failed check or plan leaves the mask
unchanged.

The final role supplies one typed key per match, even if a binding names
that role. Only keys allowed by the previous mask enter the new set.
Duplicates have no effect. Earlier masks never constrain intermediate
traversal steps.

Once a mask is empty, later clauses ending at that sort are still
validated in order, but their key streams are never consumed. Clauses
ending at the other sort still traverse the original OCEL.

## Materialization

The writer copies the declarations first, followed by objects with their
histories and outgoing relations, then events with their values and links.
The builder resolves endpoints and rebuilds the reverse indices. Input
keys stay local to the original snapshot.

- Preserve original IDs, relative order, parallel occurrences and
  self-loops. Query encounter order never determines sublog order.
- Keep declarations, including unused ones. Derive the qualifier
  vocabulary from surviving links and relations. Absence and empty text
  remain distinct.
- Keep all assignments of retained owners, including initial values
  and ties. Filtering events by time leaves each retained object's
  `value_at` answers unchanged, even outside the event window.
- Reuse query evaluation to collect internal record identities before
  Arrow output. Validate that selections belong to the input OCEL.
  Keep the original OCEL usable. A new lookup on the result must see
  only neighbours in that result.

The temporary store belongs to the result and its clones. Building a
filter with no clauses still creates an independent copy.
