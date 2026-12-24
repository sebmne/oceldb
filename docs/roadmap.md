# Query and filter roadmap

The query and filter APIs are being rebuilt on the
[algebra](../src/algebra/mod.rs) of image, preimage and set operations.
Sections 1 to 5 describe what they have to offer again.

## To do

The work goes from the top down. The public API comes first, with its
logic marked as `todo!()`, and each step fills in some of it.

- [x] Algebra: image, preimage and set operations in their simplest form
- [x] Query API: all types and methods, shortcuts complete, logic open
- [x] Query API: `events()`, `objects()` and `collect()` without any steps
- [x] Query API: steps along links and relations
- [x] Query API: `filter` with activity, type, ID, time and qualifier
- [x] Query API: attributes with `value` and `value_at`
- [x] Query API: `values` with `any` and `all`, whatever the time
- [x] Query API: `exists`, `with` and `without`
- [x] Query API: `reachable`
- [x] Query API: conditions that compare with the record of an outer filter
- [x] Query API: answer whether a path leads to an earlier or later event from
      one event for each start
- [x] Query API: read only the matching range of an object's events when
      counting, binding or testing a window of time
- [x] Query API: arithmetic with times, such as an hour before an event
- [x] Query API: `bind` with `include` and `include_at`
- [x] Query API: count the records at the end of a path
- [x] Query API: separate what users write, planning and execution
- [x] Query API: review the error messages. Reading a property after a step
      should name the right form with `filter(..).exists()`
- [ ] Filter API, in the same way
- [ ] Store: make it mathematically more correct and simpler, once query
      and filter show what they need. Points noticed so far:
  - The functions between the sets exist twice, as `Span` for the record
    handles and as `Func` in the algebra. One description should be enough.
  - `Span`, `Fibres`, `Keys` and `Strings` have methods that only the
    previous query engine used.
  - `links.event` and `in.source` are stored copies of composed functions.
    Check whether their speed justifies them.

## 1. Shorten common queries

[Filter and navigation shortcuts](api.md#shortcuts-for-filters-and-navigation)
are written in terms of the base methods and work on queries and on paths
inside a filter.
They cover time windows, membership tests, missing qualifiers, identity
comparisons against retained events or objects, and existence checks.

```rust
let orders = Query::new(&ocel).events()
    .with_activity("create")
    .objects_via("creates")
    .with_otype("order")
    .collect()?;
```

## 2. Test how many records a path reaches

[Cardinality filters](api.md#cardinality-filters) count distinct final records
per outer match. For example, `orders.filter(|o| o.events().with_activity("pay").exactly(1))`
keeps orders with one payment. Use `at_least(n)` and `at_most(n)` for one-sided bounds.

## 3. Include attributes in Arrow results

[Binding attributes](api.md#including-attributes-in-arrow-results) add
event values with `include` and object state with `include_at`, as nullable
Arrow columns.

## 4. Repeat an object path

[Bounded reachability](api.md#bounded-reachability) follows an object path
one or more times up to a given depth. For example,
`orders.reachable(3, |o| o.targets_via("contains"))` visits nested contents.
The same operation works in relative paths and cardinality filters.

## 5. Build a sublog

[`Filter::keep`](api.md#building-a-sublog-filter) accepts a traversal ending
at events or objects. Each clause reads the original OCEL. `Filter::build()`
writes the retained records and their surviving connections to an
independent temporary store.

## After the query engine rebuild

Split the Rust library into `oceldb-core`, `oceldb-mining` and the
`oceldb` facade. Start by moving the DFG miner onto the public OCEL API.
The [crate layout decision](crate-layout.md) records the boundaries,
prototype measurements and migration order.

## Open questions

Should `Direction::Both` combine incoming and outgoing relations in one
step? A possible rule is to merge the two lists in occurrence order.
Emit each occurrence once, even for a self-loop or when both endpoints
are selected. Preserve parallel occurrences and the recorded orientation.
Today callers choose `Direction::Incoming` or `Direction::Outgoing`.
