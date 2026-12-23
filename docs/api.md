# Rust API contract

This document separates the **current API** from the **target API**. The
[README](../README.md) lists the API rules. The [OCEL model](ocel.md)
defines identity, order and the meaning of a filter. Every example marked
*runnable* is compiled and run by `cargo test --doc`.

## One order, two items, one shipment

How many distinct shipments involved items contained in order `o1`?
What was the order's status at shipment?

**Current API · runnable.** The order contains `i1` and `i2`. It also has a
`replaces` relation to `i3`. Shipment `e3` links to the order and to both
contained items. Two links give `i1` different qualifiers. A second
shipment `e6` involves only `i3` and must fall outside the result.

```rust
use oceldb::{DataType, Direction, EffectiveTime, OCEL, Query, Timestamp, Value};
use std::collections::BTreeSet;

let shipped = Timestamp::from_unix_micros(10);
let paid = Timestamp::from_unix_micros(20);
let ocel = OCEL::builder()
    .object("o1", "order")
    .object("i1", "item")
    .object("i2", "item")
    .object("i3", "item")
    .object_field("order", "status", DataType::String)
    .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
    .object_value("o1", "status", paid, Value::String("paid"))
    .relation("o1", "i1", Some("contains"))
    .relation("o1", "i2", Some("contains"))
    .relation("o1", "i3", Some("replaces"))
    .event("e3", "ship", shipped)
    .event("e4", "pay", paid)
    .event("e6", "ship", Timestamp::from_unix_micros(30))
    .link("e3", "o1", Some("order"))
    .link("e3", "i1", Some("item"))
    .link("e3", "i1", Some("sample"))
    .link("e3", "i2", Some("item"))
    .link("e4", "o1", None)
    .link("e6", "i3", Some("item"))
    .build()?;

let order = ocel.object("o1").unwrap();
let shipments: BTreeSet<_> = order
    .relations(Direction::Outgoing)
    .filter(|r| r.qualifier() == Some("contains"))
    .map(|r| r.target())
    .filter(|item| item.otype().name() == "item")
    .flat_map(|item| item.links())
    .map(|link| link.event())
    .filter(|event| event.activity().name() == "ship")
    .map(|event| event.id())
    .collect();

assert_eq!(shipments, BTreeSet::from(["e3"]));
for id in shipments {
    let shipment = ocel.event(id).unwrap();
    assert_eq!(shipment.links().len(), 4);
    let status = order.value_at("status", shipment.time())?;
    assert_eq!(status, Some(Value::String("open")));
}
let last = order.history("status")?.last();
assert_eq!(last, Some((paid.into(), Value::String("paid"))));

// The same traversal as a query. Projection to events handles deduplication.
let shipments = Query::new(&ocel)
    .objects()
    .with_id("o1")
    .targets_via("contains")
    .with_otype("item")
    .events()
    .with_activity("ship")
    .collect()?;

assert_eq!(shipments.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

There are **three matching links**, **two distinct items** and **one
shipment**. Reading `e3` through any of these links still exposes all four
of its links, including the link to `o1`. The selection determines which
events qualify. Each event keeps its full context in the original log.

## Counting links and walks

**Current API · runnable.** Suppose the order has two recorded `contains`
relations to the same item. Three links connect that item to one shipment.
An iterator visits each link once per relation. Collecting the items into
a set first visits each item's links only once.

```rust
use oceldb::{Direction, OCEL, Timestamp};
use std::collections::HashSet;

let ocel = OCEL::builder()
    .object("o1", "order")
    .object("i1", "item")
    .relation("o1", "i1", Some("contains"))
    .relation("o1", "i1", Some("contains"))
    .event("e3", "ship", Timestamp::from_unix_micros(10))
    .link("e3", "i1", Some("item"))
    .link("e3", "i1", Some("item"))
    .link("e3", "i1", Some("sample"))
    .build()?;

let order = ocel.object("o1").unwrap();
let item_visits = || order.relations(Direction::Outgoing).map(|r| r.target());
let walks = item_visits().flat_map(|item| item.links());
assert_eq!(walks.count(), 6);

let items: HashSet<_> = item_visits().collect();
assert_eq!(items.len(), 1);
let links: Vec<_> = items.iter().flat_map(|item| item.links()).collect();
assert_eq!(links.len(), 3);
let shipments: HashSet<_> = links.iter().map(|link| link.event()).collect();
assert_eq!(shipments.len(), 1);
# Ok::<(), oceldb::BuildError>(())
```

In a [query](#typed-graph-navigation), `targets()` returns distinct objects
per retained tuple. The [query algebra](algebra.md) explains
when this projection changes the answer.

## Lookups and declarations

**Current API · runnable.** A lookup by name or ID returns an `Option`. An
unknown name is an ordinary answer, not an error, as for a map.

```rust
use oceldb::{DataType, OCEL};

let ocel = OCEL::builder()
    .activity("ship")
    .otype("item")
    .object("o1", "order")
    .object_field("order", "status", DataType::String)
    .build()?;

let order = ocel.object("o1").unwrap().otype();
let status = order.field("status").unwrap();
assert_eq!(status.name(), "status");
assert_eq!(status.data_type(), DataType::String);
assert!(order.field("statsu").is_none());
assert_eq!(ocel.otype("item").unwrap().fields().len(), 0);
assert!(ocel.activity("shpi").is_none());
# Ok::<(), oceldb::BuildError>(())
```

`ocel.activities()` and `ocel.otypes()` enumerate each name once in order of
first mention. Explicit declarations, field owners and instances share the
same key within a catalogue. The two catalogues are independent. Field
names must be unique within their owner.

$F_E$ and $F_O$ are different sorts. An activity and an object type can
declare identically named fields of the same data type and still have
distinct fields: reading an event field on an object is
`FieldError::WrongOwner`.

### Missing values

A read by name separates two questions. Is the field declared for the
record? That is the `Result`. Does it have a value? That is the `Option`.

| Case | `event.value(name)`, `object.value_at(name, t)` | `object.history(name)` |
|---|---|---|
| Misspelled field `statsu` | `Err(Undeclared)` | `Err(Undeclared)` |
| Field of another activity or type | `Err(WrongOwner)` | `Err(WrongOwner)` |
| Declared field with no assignments | `Ok(None)` | Empty |
| First dated value lies after `t`, no initial value | `Ok(None)` | Includes the later assignment |
| Assigned zero, false or empty text | `Ok(Some(…))` | Includes the assignment |

**Current API · runnable.**

```rust
use oceldb::{DataType, EffectiveTime, FieldError, OCEL, Timestamp, Value};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .object_field("order", "status", DataType::String)
    .object_field("order", "note", DataType::String)
    .object("o1", "order")
    .object_value("o1", "status", t(20), Value::String("paid"))
    .object_value("o1", "status", t(20), Value::String("refunded"))
    .build()?;

let o1 = ocel.object("o1").unwrap();
assert!(matches!(o1.value_at("statsu", t(30)), Err(FieldError::Undeclared(_))));
assert_eq!(o1.value_at("note", t(30))?, None);
assert_eq!(o1.value_at("status", t(10))?, None);
// At equal times the last assignment in input order wins.
assert_eq!(o1.value_at("status", t(20))?, Some(Value::String("refunded")));
// History keeps every assignment.
let history: Vec<_> = o1.history("status")?.collect();
assert_eq!(history, [
    (EffectiveTime::At(t(20)), Value::String("paid")),
    (EffectiveTime::At(t(20)), Value::String("refunded")),
]);
# Ok::<(), Box<dyn std::error::Error>>(())
```

An event has at most one assignment per field. An object is read at a time.
`object.value_at(name, t)` includes assignments that take effect at `t`.
Within one field the assignment with the greatest effective time wins. At
equal effective times the last one in input order wins.
`EffectiveTime::Initial` precedes every timestamp.
[History](ocel.md#initial-values-and-history) retains every assignment,
initial values first, then by effective time.

`event.values()` and `object.values_at(t)` yield every field that has a
value, at most once per field, with its value.

## Typed graph navigation

`Query::new(&ocel)` borrows the OCEL. Each call to `events()` or
`objects()` starts an independent plan. Building the traversal reads no
records. Execute it synchronously with `collect()?` for a single Arrow
batch or `batches()?` for an iterator over batches.

```rust
use oceldb::{Direction, OCEL, Query};
use oceldb::query::{ObjectVar, Traversal};

fn related_objects(ocel: &OCEL) -> Traversal<'_, ObjectVar> {
    Query::new(ocel)
        .events()
        .links()
        .objects()
        .relations(Direction::Outgoing)
        .targets()
}
```

In `Traversal<'a, S>`, `'a` is the lifetime of the borrowed OCEL. The
variable type `S` determines which steps Rust accepts at this position.
For example, only objects can start a `relations(direction)` step. Each step takes
ownership of the preceding traversal. Use `clone()` to copy a plan before
following two paths from the same point.

| Current role | Step | Next role |
|---|---|---|
| `EventVar` or `ObjectVar` | `links()` | `LinkVar` |
| `LinkVar` | `events()` | `EventVar` |
| `LinkVar` | `objects()` | `ObjectVar` |
| `ObjectVar` | `relations(Direction::Outgoing)` or `relations(Direction::Incoming)` | `RelationVar` |
| `ObjectVar` | [`reachable(max_depth, step)`](#bounded-reachability) | `ObjectVar` |
| `RelationVar` | `sources()` or `targets()` | `ObjectVar` |

By default each [traversal step](algebra.md#logical-plan) keeps each
destination once. Two links to one object remain distinct at `links()` and reach
one object at `objects()`. For incoming relations the current object is
the recorded target, so `sources()` visits its predecessors.

### Shortcuts for filters and navigation

The same methods work on the main traversal and on [relative paths](#existence-predicates).
Each shortcut builds the same plan as its expanded form.

| From | Shortcut | Expanded form |
|---|---|---|
| Event or object | `with_id(id)` | `filter(\|x\| x.id().eq(id))` |
| Event | `with_activity(name)` | `filter(\|e\| e.activity().eq(name))` |
| Object | `with_otype(name)` | `filter(\|o\| o.otype().eq(name))` |
| Link or relation | `with_qualifier(q)` | `filter(\|edge\| edge.qualifier().eq(q))` |
| Link or relation | `without_qualifier()` | `filter(\|edge\| edge.qualifier().is_null())` |
| Event | `before(t)`, `after(t)` | `filter(\|e\| e.time().lt(t))`, `filter(\|e\| e.time().gt(t))` |
| Event | `during(start..end)` | `filter(\|e\| e.time().ge(start).and(e.time().lt(end)))` |
| Any role | `with(path)`, `without(path)` | `filter(\|v\| path(v).exists())`, `filter(\|v\| path(v).exactly(0))` |
| Event | `objects()` | `links().objects()` |
| Object | `events()` | `links().events()` |
| Object | `targets()` | `relations(Direction::Outgoing).targets()` |
| Object | `sources()` | `relations(Direction::Incoming).sources()` |

Use `objects_via(q)`, `events_via(q)`, `targets_via(q)` or `sources_via(q)`
to follow only edges with qualifier `q`. For example, `targets_via("contains")`
expands to `relations(Direction::Outgoing).with_qualifier("contains").targets()`.
An empty string matches an explicitly empty qualifier. To match a missing
qualifier, use `without_qualifier()` on the edge.
Keep the explicit edge step when you need to [bind](#retaining-roles-with-bind)
individual occurrences.

Use `with_ids`, `with_activities`, `with_otypes` and `with_qualifiers` to
match any value in a list. For example, `with_activities(["pay", "refund"])`
expands to `filter(|e| e.activity().is_in(["pay", "refund"]))`. An empty
list matches nothing. All activity and object type names must be declared.

`during` takes a Rust range of timestamps. Use `start..=end` to include
both ends, `start..` or `..end` for one bound, and `..` for all events.
`before` and `after` exclude ties. They also accept a retained event's time
or the time of an enclosing event in a relative path.

### Bounded reachability

`reachable(max_depth, step)` visits the objects reached by repeating
`step` from one through `max_depth` times. The closure runs once to build
the path. Each repetition starts and ends at an object.

```rust
use oceldb::{OCEL, Query};

let ocel = OCEL::builder()
    .object("shipment", "shipment")
    .object("box", "box")
    .object("item", "item")
    .relation("shipment", "box", Some("contains"))
    .relation("box", "item", Some("contains"))
    .build()?;

let shipments = Query::new(&ocel).objects().with_otype("shipment");
let contents = shipments.clone()
    .bind("shipment")
    .reachable(2, |o| o.targets_via("contains"))
    .with_otype("item")
    .bind("item")
    .collect()?;
assert_eq!(contents.num_rows(), 1);

let matches = shipments.filter(|s| {
    s.reachable(2, |o| o.targets_via("contains")).with_otype("item").exactly(1)
});
assert_eq!(matches.collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The filter after `reachable` selects items while allowing the search to
pass through the box. Moving `with_otype("item")` inside the step would
reject the box on the first repetition and leave the result empty.
One step can also cross an event. For example,
`reachable(3, |o| o.events_via("FROM").objects_via("TO"))` follows up to
three sender-to-recipient transfers. The step has its own variable scope
and can read previously [bound roles](#retaining-roles-with-bind).

Starts are processed in encounter order, with a breadth-first search
from each. Each destination appears once per retained tuple, even across
parallel relations or multiple routes. Bind the start to get distinct
start–destination pairs. A search can return its own start through a
cycle. At depth zero the path is validated and yields no matches.

Rust rejects a step that ends at an event.

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().reachable(2, |o| o.events());
}
```

### Retaining roles with `bind()`

Use `bind()` to keep the current record while continuing along the same
path. For example, to find shipments after payment, retain the payment
so the filter can read its time. Retain the order as well to get a row
per payment, order and shipment.

```rust
use oceldb::{OCEL, Query, Timestamp};
use oceldb::query::binding;

let ocel = OCEL::builder()
    .event("p", "pay", Timestamp::from_unix_micros(1))
    .event("s", "ship", Timestamp::from_unix_micros(2))
    .object("a", "order")
    .object("b", "order")
    .link("p", "a", None)
    .link("p", "b", None)
    .link("s", "a", None)
    .link("s", "b", None)
    .build()?;

let payment = binding::event("payment");
let shipments = Query::new(&ocel).events()
    .with_activity("pay")
    .bind(payment)
    .objects()
    .with_otype("order")
    .bind("order")
    .events()
    .with_activity("ship")
    .after(payment.time())
    .bind("shipment")
    .collect()?;

assert_eq!(shipments.num_rows(), 2);
assert!(shipments.column_by_name("payment.time").is_some());
assert!(shipments.column_by_name("order.id").is_some());
assert!(shipments.column_by_name("shipment.id").is_some());
# Ok::<(), Box<dyn std::error::Error>>(())
```

Omitting `.bind("order")` yields one payment–shipment pair. Retaining a
link or relation distinguishes parallel occurrences even when all their
output columns are identical. A binding preserves the current matches.
It cannot recover occurrences discarded by an earlier projection.

When a path revisits an event or object, use `matching(handle)` to keep
the bound record or `excluding(handle)` to skip it. Both compare IDs
within the same kind. For example, `objects().with_otype("order").bind(order).events().objects().excluding(order)`
finds other objects that share an event with each starting order, where
`order` is a typed object binding. Links and relations have separate
occurrence identities, so these shortcuts are available only on nodes.

A name labels the current role. For example, `objects().bind("order")`
includes every object type. Add `filter(|o| o.otype().eq("order"))` to
restrict the result to orders.

Pass `&str`, `&String` or `String` for an output name. To read a retained
role in a later filter, including inside `exists()`, use `binding::event`, `binding::object`,
`binding::link` or `binding::relation`. The handle exposes the same scalar
properties and attributes as a filter variable of that kind. For example,
`order.value_at("status", payment.time())` reads a retained object's state
at the retained payment's time.

Handles refer to names within a traversal. The plan owns each name.
Only the main traversal can bind a role, and each role can be bound once.
Names must be nonempty, unique and contain no dots. A reference needs a
preceding binding of the same kind and name. Both execution methods report
violations as `QueryError::InvalidPlan` before scanning the OCEL.

### Including attributes in Arrow results

Use `include` on an event binding and `include_at` on an object binding.
Each call appends a nullable column after the binding's standard columns
in the order requested. The binding handle remains available to later
filters and time references.

This order changes state between two payments. Each row shows the status
at its own payment time, including a change at that exact instant.

```rust
use arrow_array::LargeStringArray;
use oceldb::{DataType, EffectiveTime, OCEL, Query, Timestamp, Value};
use oceldb::query::binding;

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .event_field("pay", "amount", DataType::Float)
    .event_field("pay", "currency", DataType::String)
    .object_field("order", "status", DataType::String)
    .object("o", "order")
    .object_value("o", "status", EffectiveTime::Initial, Value::String("open"))
    .object_value("o", "status", t(5), Value::String("paid"))
    .event("p1", "pay", t(4))
    .event("p2", "pay", t(5))
    .event_value("p1", "amount", Value::Float(10.0))
    .event_value("p2", "amount", Value::Float(20.0))
    .event_value("p1", "currency", Value::String("EUR"))
    .link("p1", "o", None)
    .link("p2", "o", None)
    .build()?;

let payment = binding::event("payment");
let order = binding::object("order");
let rows = Query::new(&ocel)
    .events().with_activity("pay")
    .bind(payment.include("amount").include("currency"))
    .objects().with_otype("order")
    .bind(order.include_at("status", payment.time()))
    .collect()?;

let status = rows.column_by_name("order.status").unwrap()
    .as_any().downcast_ref::<LargeStringArray>().unwrap();
assert_eq!(status.iter().collect::<Vec<_>>(), [Some("open"), Some("paid")]);
assert_eq!(rows.column_by_name("payment.currency").unwrap().null_count(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

`include_at` accepts a `Timestamp` or the time of a previously bound event.
Each field name must be unique within its binding, including the standard
columns. A duplicate column or an invalid time reference yields
`QueryError::InvalidPlan`.

A bare field name must have a single type across its catalogue. For mixed
types, use a [typed selector](#attribute-filters) such as
`payment.include(field::float("amount"))`. Unset values and records without
a matching declaration both produce Arrow nulls. The filter API still
distinguishes these cases. Unknown names, ambiguous names and type mismatches
produce the same errors as attribute filters, even on an empty result.

| OCEL type | Arrow type |
|---|---|
| Integer | `Int64` |
| Float | `Float64` |
| Boolean | `Boolean` |
| String | `LargeUtf8` |
| Time | `Timestamp(Microsecond, UTC)` |

### Collecting an Arrow batch

`collect(&self)` returns `Result<RecordBatch, QueryError>`. Each call runs
the traversal again. The batch owns its buffers and can outlive the OCEL.
The entire output must fit in memory.

```rust
use oceldb::{OCEL, Query, Timestamp};

let ocel = OCEL::builder()
    .event("e1", "create", Timestamp::from_unix_micros(10))
    .object("o1", "order")
    .link("e1", "o1", Some("creates"))
    .link("e1", "o1", Some("creates"))
    .build()?;

let links = Query::new(&ocel).events().links()
    .filter(|l| l.qualifier().eq("creates"));
assert_eq!(links.collect()?.num_rows(), 2);

let occurrences = links.clone().with_occurrence_ids().collect()?;
assert!(occurrences.column_by_name("occurrence_id").is_some());

let orders = links.objects().collect()?;
assert_eq!(orders.num_rows(), 1);
assert!(orders.column_by_name("otype").is_some());
# Ok::<(), Box<dyn std::error::Error>>(())
```

Each binding contributes its columns in binding order, prefixed with its
name and a dot. An unbound final role adds its columns last without a
prefix. A bound final role appears once. Empty batches have the same schema.

| Role | Columns in order |
|---|---|
| Event | `id`, `activity`, `time` |
| Object | `id`, `otype` |
| Link | `event`, `object`, `qualifier` |
| Relation | `source`, `target`, `qualifier` |

Use `with_occurrence_ids()` anywhere on the traversal to append a
non-null `UInt32` column to each link and relation in the result. For
example, `links().bind("line").objects().with_occurrence_ids()` includes
`line.occurrence_id`. The ID identifies one recorded occurrence within
the same store and edge kind, in either direction and across batches.
Link IDs and relation IDs have separate namespaces. Reimporting the
data can assign different IDs. This option only affects the schema.
Bind an edge before following it to keep it in the result.

Endpoints contain external IDs. All text uses Arrow `LargeUtf8` so a
column can hold more than 2 GiB of text. Qualifiers and included attributes are nullable.
`time` has type `Timestamp(Microsecond, UTC)`. Attributes vary by
declaration and are outside the default schema. Results follow first
encounter during traversal. A path through objects can therefore return
events in a different order than an event scan.

Before visiting records, execution checks every branch for unknown
activity and object type literals. These return `QueryError::UnknownActivity`
or `QueryError::UnknownOType` even when the input is empty. An unknown
ID or qualifier matches no records.

### Streaming Arrow batches

`batches(&self)` prepares the traversal once. Each call to `next()`
produces up to 4,096 rows. Only the last batch can be shorter. An empty
result yields no batches. The iterator implements `Send` and can move to
a scoped worker thread. It borrows the traversal, while each batch owns
its buffers and can outlive the OCEL.

```rust
use oceldb::{OCEL, Query, QueryError};
use oceldb::query::RecordBatch;

fn visit_links(ocel: &OCEL, mut visit: impl FnMut(RecordBatch)) -> Result<(), QueryError> {
    let links = Query::new(ocel).events().links();
    for batch in links.batches()? {
        visit(batch?);
    }
    Ok(())
}
```

Planning errors are returned by `batches()` before iteration starts.
If Arrow rejects a batch, the iterator yields that error once and ends.
Dropping the iterator stops execution immediately.

The batches have the same schema and row order as `collect()`. Projection
to events or objects deduplicates per combination of retained records,
including across batch boundaries. Processing and releasing each batch in turn
limits the number of output rows held at once. Memory use also depends
on string lengths and the sets of destinations already reached.
Repeated paths also retain a queue of pending objects and the depths
at which objects have been explored.

### Scalar filters

`filter` restricts the current role. Its closure runs once while building
the plan. It receives a symbolic variable and returns a condition. The
plan owns the comparison values, so a borrowed string can be dropped
after the call.

```rust
use oceldb::{OCEL, Query, Timestamp};
use oceldb::query::{ObjectVar, Traversal};

fn created_orders(ocel: &OCEL, start: Timestamp, end: Timestamp) -> Traversal<'_, ObjectVar> {
    Query::new(ocel)
        .events()
        .filter(|e| e.activity().eq("create"))
        .filter(|e| e.time().ge(start).and(e.time().lt(end)))
        .links()
        .filter(|link| link.qualifier().eq("creates"))
        .objects()
        .filter(|o| o.otype().eq("Order"))
}
```

The time window includes `start` and excludes `end`. The qualifier belongs
to the link, so its filter precedes `objects()`.

| Role | Properties | Comparisons |
|---|---|---|
| Event | `id()`, `activity()` | `eq`, `is_in` |
| Event | `time()` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Event | `value(name)` | [Attribute comparisons](#attribute-filters) |
| Object | `id()`, `otype()` | `eq`, `is_in` |
| Object | `value_at(name, time)` | [Attribute comparisons](#attribute-filters) |
| Link or relation | `qualifier()` | `eq`, `is_in`, `is_null`, `is_not_null` |

`is_in(values)` works on any comparable scalar, including attributes.
It builds one equality per value joined by `or`, so prefer short lists.
Duplicates never multiply results. An empty list yields false even for
missing values. Field names and bindings are still validated.
`is_not_null()` is the negation of `is_null()`.

Negate equality with `!`, as in `filter(|e| !e.activity().eq("cancel"))`.
With `use std::ops::Not;` in scope, `e.activity().eq("cancel").not()`
builds the same condition.

Use `and` and `or` to combine conditions within one filter. A comparison
involving a missing qualifier is unknown. Negation preserves that unknown
value. As in SQL, false dominates `and`, true dominates `or`, and filters
keep only true results. To include missing qualifiers, use `is_null()`.
For example, `r.qualifier().is_null().or(r.qualifier().eq(""))` covers
both missing and empty qualifiers. Each `Traversal::filter` has its own scope.
Reuse a condition by passing a function that builds it from the current
variable.

### Attribute filters

Use `e.value(name)` on events and `o.value_at(name, time)` on objects.
The time can be a `Timestamp` or the time of an event visible in the
same filter. The [history rules](#missing-values) also apply to queries.
The following traversal keeps payments over 100 for an order that was
open at the time of payment.

```rust
use oceldb::{DataType, EffectiveTime, OCEL, Query, Timestamp, Value};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .event_field("pay", "amount", DataType::Float)
    .object_field("order", "status", DataType::String)
    .object("o1", "order")
    .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
    .object_value("o1", "status", t(20), Value::String("closed"))
    .event("p1", "pay", t(10))
    .event("p2", "pay", t(20))
    .event_value("p1", "amount", Value::Float(120.0))
    .event_value("p2", "amount", Value::Float(150.0))
    .link("p1", "o1", None)
    .link("p2", "o1", None)
    .build()?;

let payments = Query::new(&ocel).events()
    .filter(|e| e.activity().eq("pay"))
    .filter(|e| e.value("amount").gt(100.0))
    .filter(|e| {
        e.links().objects()
            .filter(|o| o.otype().eq("order"))
            .filter(|o| o.value_at("status", e.time()).eq("open"))
            .exists()
    });
assert_eq!(payments.collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The planner resolves a bare name across all declaring activities for an
event or all declaring object types for an object. Both catalogues are
independent. If the name has several types, choose one explicitly with
`oceldb::query::field`. The selection applies to every declaration of
that name and type. Values keep their original types.

| OCEL type | Rust type | Explicit selector | Comparisons |
|---|---|---|---|
| Integer | `i64` | `field::integer("quantity")` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Float | `f64` | `field::float("amount")` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Boolean | `bool` | `field::boolean("approved")` | `eq`, `is_in` |
| String | `String` | `field::string("status")` | `eq`, `is_in` |
| Time | `Timestamp` | `field::time("deadline")` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |

```rust
use oceldb::{DataType, OCEL, Query, QueryError, Timestamp, Value};
use oceldb::query::field;

let ocel = OCEL::builder()
    .event_field("pay", "amount", DataType::Float)
    .event_field("adjust", "amount", DataType::Integer)
    .event("p", "pay", Timestamp::from_unix_micros(1))
    .event_value("p", "amount", Value::Float(150.0))
    .build()?;
let events = Query::new(&ocel).events();
let mixed = events.clone().filter(|e| e.value("amount").gt(100.0));
assert!(matches!(mixed.collect(), Err(QueryError::AmbiguousField(_))));

let large = events.filter(|e| e.value(field::float("amount")).gt(100.0));
assert_eq!(large.collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The comparison usually determines the expected Rust type. For a null
test or a comparison between two attributes, supply a type where needed,
as in `e.value::<String>("note").is_null()` or
`e.value::<i64>("count").ge(e.value("minimum"))`. A Rust type annotation
still requires the bare name to be unambiguous.

| State on the current record | Comparison | `is_null()` | `is_not_null()` |
|---|---|---|---|
| Selected field with a value, including zero, false or empty text | Compare the value | False | True |
| Selected field with no value at the requested time | Unknown | True | False |
| No matching declaration on this activity or object type | Unknown | Unknown | Unknown |

Negation preserves unknown. A filter keeps only true results.
Both `collect()` and `batches()` check all branches before scanning, even
on empty inputs. Other filters do not narrow the catalogue used for
validation. An absent name yields `QueryError::UnknownField`, conflicting
types on a bare name yield `QueryError::AmbiguousField`, and an unavailable
requested type yields `QueryError::FieldTypeMismatch`.

### Existence predicates

Navigation from a variable inside `filter` builds a relative `Path`.
`exists()` turns it into a condition on the current match. A path with
no matches makes the condition false. Multiple matches still keep the
outer match only once.

Use `with` or `without` when the entire condition is a single existence
check. Both keep the current role. For example, this query returns orders
with a payment but no shipment.

```rust
use oceldb::{OCEL, Query};
use oceldb::query::{ObjectVar, Traversal};

fn awaiting_shipment(ocel: &OCEL) -> Traversal<'_, ObjectVar> {
    Query::new(ocel).objects().with_otype("order")
        .with(|order| order.events().with_activity("pay"))
        .without(|order| order.events().with_activity("ship"))
}
```

Use `exists()` directly to combine several conditions in a filter.

```rust
use oceldb::{OCEL, Query};
use oceldb::query::{EventVar, Traversal};

fn order_creations(ocel: &OCEL) -> Traversal<'_, EventVar> {
    Query::new(ocel).events().filter(|e| {
        e.objects_via("creates").with_otype("Order").exists()
    })
}
```

The link marked `creates` must lead to the order. Two separate `exists()`
conditions joined with `and` could use different links. Negate the whole
condition to express absence. For example, `!e.links().exists()` keeps
events without any links.

A nested filter can refer to an outer variable. Here a shipment qualifies
if at least one directly linked order has a strictly earlier payment.
A payment at the very same timestamp does not qualify.

```rust
use oceldb::{OCEL, Query};
use oceldb::query::{EventVar, Traversal};

fn shipments_paid_earlier(ocel: &OCEL) -> Traversal<'_, EventVar> {
    Query::new(ocel)
        .events()
        .with_activity("ship")
        .with(|ship| {
            ship.objects()
                .with_otype("Order")
                .events()
                .with_activity("pay")
                .before(ship.time())
        })
}
```

A role introduced in a path is local to that branch. Only the condition
is visible outside it.

### Cardinality filters

`with` and `without` take a path. Use `filter` for a condition such as
`at_least(n)`, `at_most(n)` or `exactly(n)`. Each test counts distinct
records at the end of the path for one outer match. It keeps the outer
columns unchanged.

| Requirement | Meaning |
|---|---|
| `with(\|o\| o.events())` | At least one linked event, equivalent to `filter(\|o\| o.events().at_least(1))` |
| `without(\|o\| o.events())` | No linked events, equivalent to `filter(\|o\| o.events().exactly(0))` |
| `filter(\|o\| o.events().at_most(2))` | Zero, one or two linked events |
| `filter(\|o\| o.links().exactly(2))` | Two recorded links, even if they lead to the same event |

This order contains two items shipped together. The shipment counts once
even though both items lead to it. Its two links count separately.

```rust
use oceldb::{OCEL, Query, Timestamp};

let ocel = OCEL::builder()
    .object("o", "order")
    .object("x", "item")
    .object("y", "item")
    .relation("o", "x", Some("contains"))
    .relation("o", "y", Some("contains"))
    .event("s", "ship", Timestamp::from_unix_micros(1))
    .link("s", "x", None)
    .link("s", "y", None)
    .build()?;

let orders = Query::new(&ocel).objects().with_otype("order")
    .filter(|o| o.targets_via("contains").at_least(2))
    .filter(|o| o.targets_via("contains").events().with_activity("ship").exactly(1))
    .collect()?;
assert_eq!(orders.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

All three methods return a `Condition`. Combine them with `and`, `or` and
`!` directly, as in `filter(|o| o.events().exactly(2).or(o.targets().exists()))`.
All names and bindings are validated even for `at_least(0)`.

Rust rejects a condition in either path shortcut.

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().with(|o| o.events().exactly(1));
}
```

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().without(|o| o.events().exactly(1));
}
```

A condition also ends navigation.

```compile_fail,E0599
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().filter(|o| o.events().exactly(1).objects());
}
```

Existence tests, cardinality tests and repeated paths share a limit of
64 nested relative paths. A `reachable` step contributes one level
regardless of its `max_depth`.
At more than 64 levels, both `collect()` and `batches()` return
`QueryError::InvalidPlan`. Independent paths and navigation steps within
one path do not increase the nesting depth.

## Building a sublog filter

[`Filter`](../src/engine/filter/README.md) describes which events and
objects to keep in a [restricted OCEL](ocel.md#restricting-a-log).
Call `build()` to evaluate the plan and return an independent OCEL.

Each `keep` calls its closure once with a fresh `Query` on the original
OCEL. It stores the resulting traversal without scanning the log.
The final role determines which set the clause restricts.

```rust
use oceldb::{Filter, FilterError, OCEL};

fn shipped_items(ocel: &OCEL) -> Result<OCEL, FilterError> {
    Filter::new(ocel)
        .keep(|q| q.events().with_activity("ship"))
        .keep(|q| q.events().with_activity("ship").objects())
        .keep(|q| q.objects().with_otype("item"))
        .build()
}
```

The first clause selects shipments. The two object clauses intersect,
keeping items involved in a shipment. Removing the first clause would
leave **all** events eligible. A clause never changes the graph seen
by another clause. To allow several activities, use one clause with
`with_activities(["pay", "ship"])`.

The result keeps all activity, object type and field declarations.
Retained records keep their IDs, relative order, values and full object
histories. Every link or relation between surviving endpoints remains,
including parallel occurrences and self-loops. To evaluate another
condition on the reduced graph, start a new `Filter` on the result.

Each `build()` writes a new temporary store through `OCELBuilder`, even
without clauses. Record handles and indices belong to that store. The
result can outlive the input. The first invalid clause returns
`FilterError::Query`. Store creation failures return `FilterError::Build`.

Use `S: FilterTarget` in a generic helper that accepts either kind of
traversal. The trait is sealed. Only `EventVar` and `ObjectVar` implement it.

```rust
use oceldb::query::Traversal;
use oceldb::{Filter, FilterError, FilterTarget, OCEL, Query};

fn sublog<'a, S: FilterTarget>(
    ocel: &'a OCEL,
    select: impl FnOnce(Query<'a>) -> Traversal<'a, S>,
) -> Result<OCEL, FilterError> {
    Filter::new(ocel).keep(select).build()
}
```

Links and relations may occur along the path. Finish at an event or
object before returning the traversal.

```compile_fail,E0277
use oceldb::{Filter, OCEL};

fn invalid(ocel: &OCEL) {
    let _ = Filter::new(ocel).keep(|q| q.events().links());
}
```

## Changes still planned

| Operation | Today | Target |
|---|---|---|
| `events()`, `objects()`, `links()`, `relations(direction)`, `fields()` | Iterators | Reusable selections with explicit execution |
| `Direction` | `Outgoing`, `Incoming` | Also `Both` |

The sections below describe an earlier **selection proposal** for the
record API. Its asynchronous methods do not apply to [typed graph
traversals](#typed-graph-navigation).

## Selections and navigation

A selection borrows the log and owns its query state. It can outlive
the temporary handle that created it and the name supplied to a filter.
Building a chain is synchronous. Evaluation is lazy. Each execution
has its own cursor and may repeat work. A record returned by a stream
continues to borrow the log after that stream closes.

| From | Operation | What counts as one member |
|---|---|---|
| `OCEL` or `Activity` | `events()` → `EventSet` | One event in the log or activity |
| `OCEL` or `OType` | `objects()` → `ObjectSet` | One object in the log or object type |
| `Event` or `EventSet` | `links()` → `LinkSet` | One recorded link |
| `Object` or `ObjectSet` | `links()` → `LinkSet` | One recorded link |
| `Object` or `ObjectSet` | `relations(direction)` → `RelationSet` | One recorded relation |
| `LinkSet` | `events()`, `objects()` | One distinct endpoint of the requested kind |
| `RelationSet` | `sources()`, `targets()` | One distinct object at the recorded end |

`object.events()` means `object.links().events()`. The same shortcut works
on an `ObjectSet`. In the opposite direction, `event.objects()` means
`event.links().objects()`, also for an `EventSet`. Use `with_qualifier`
**before** projecting when the label matters. Two equal rows remain two
occurrences. After projection an endpoint appears once, regardless of how
many paths reached it. A per-order report must retain the order alongside
each event.

Both `Link` and `Relation` expose `qualifier()`. Missing text differs
from `Some("")`. A link exposes `event()` and `object()`. A relation
always exposes its recorded `source()` and `target()`.

| Direction | A relation qualifies when |
|---|---|
| `Outgoing` | Its source is selected. |
| `Incoming` | Its target is selected. |
| `Both` | At least one endpoint is selected. |

For `{o1, i1}`, `Both` yields three relations. The relation from `o1`
to `i1` is reached twice and counted once. The same rule counts a
self-loop once. If the input contains two copies, each copy still counts.

Union, intersection and difference require the same kind of member and
the same originating log. Two independently built logs remain distinct
even when all IDs and values agree. The same check applies to `contains`.

A set specifies membership. The current event iterator follows time order.
Use an explicitly ordered traversal when the [order](ocel.md#order-and-equality)
matters, for example to find the first event in a timeline.
[Restricting a log](ocel.md#restricting-a-log) creates a separate context.
Selecting events by time leaves object histories intact.

## Execution and errors

A direct lookup returns `None` for an unknown ID, declaration or field.
A selection filter accepts a name directly. Validate names against the
relevant catalogue as soon as possible. Preserve the failing operation,
input and cause through later steps, even if the selection changes kind.

```rust,ignore
let item = ocel.object("i1").unwrap();
let shipments = item.events().with_activity("ship");
assert_eq!(shipments.count().await?, 1);
assert_eq!(shipments.count().await?, 1);

let payments = item.events().with_activity("pay");
assert!(payments.is_empty().await?);

let invalid = payments.with_activity("shpi").objects();
assert!(invalid.count().await.is_err());
```

The example declares `pay`, but the item never participates in payment.
The unknown activity `shpi` remains an error even on this empty selection.
An incompatible log also produces a selection error when combining sets.
Report known errors at execution before scanning or returning an early
answer.

| Request | Behaviour |
|---|---|
| `count().await?`, `is_empty().await?`, `contains(&event).await?` | Evaluate enough of the selection to answer the question. |
| `collect().await?` | Materialize all members. |
| `stream().await?` | Open one traversal. Opening and subsequent reads may fail separately. |

The target keeps asynchronous execution at the selection boundary.
An in-memory operation can complete immediately. Individual methods
do not start a runtime. Streaming lets callers consume results incrementally.
Deduplication and sorting can still need intermediate memory. Storage,
indexes and any future query backend stay private.

## Open decisions

- Which public error and borrowed value types best express these outcomes?
- Should a qualifier absent from the log match zero occurrences or
  produce a diagnostic? [Qualifiers](ocel.md#qualifiers) have no independent
  declarations. Activity and object type names do.
- How should callers request an ordered timeline?
- What happens to ongoing work when callers drop a stream?
