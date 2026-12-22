# Query roadmap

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
