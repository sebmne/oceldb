# Query and filter roadmap

The [current API](api.md#typed-graph-navigation) follows paths through an
OCEL and returns Arrow batches. Grouping and aggregation belong in the
table layer after traversal.

## 1. Shorten common queries (implemented)

[Filter and navigation shortcuts](api.md#shortcuts-for-filters-and-navigation)
use the existing plan operations on both main traversals and relative paths.
They cover time windows, membership tests, missing qualifiers, identity
comparisons against retained events or objects, and existence checks.

```rust
let orders = Query::new(&ocel).events()
    .with_activity("create")
    .objects_via("creates")
    .with_otype("order")
    .collect()?;
```

## 2. Test how many records a path reaches (implemented)

[Cardinality filters](api.md#cardinality-filters) count distinct final records
per outer match. For example, `orders.filter(|o| o.events().with_activity("pay").exactly(1))`
keeps orders with one payment. Use `at_least(n)` and `at_most(n)` for one-sided bounds.

## 3. Include attributes in Arrow results (implemented)

[Binding attributes](api.md#including-attributes-in-arrow-results) add
event values with `include` and object state with `include_at`. Both
execution methods use the same nullable Arrow types and column order.

## 4. Repeat an object path (implemented)

[Bounded reachability](api.md#bounded-reachability) follows an object path
one or more times up to a given depth. For example,
`orders.reachable(3, |o| o.targets_via("contains"))` visits nested contents.
The same operation works in relative paths and cardinality filters.

## 5. Build a sublog (implemented)

[`Filter::keep`](api.md#building-a-sublog-filter) accepts a traversal ending
at events or objects. Each clause reads the original OCEL. `Filter::build()`
writes the retained records and their surviving connections to an
independent temporary store.

## Open questions

Should `Direction::Both` combine incoming and outgoing relations in one
step? A possible rule is to merge the two lists in occurrence order.
Emit each occurrence once, even for a self-loop or when both endpoints
are selected. Preserve parallel occurrences and the recorded orientation.
Today callers choose `Direction::Incoming` or `Direction::Outgoing`.

## Execution strategy

Keep the general interpreter for traversal and reachability. Revisit
specialized execution when a recurring workload justifies the extra code.
The [performance study](query-performance.md) records the measurements
and trade-offs. Use the [benchmark suite](benchmarks.md) to compare changes.
