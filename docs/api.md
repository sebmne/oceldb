# Rust API contract

Choose an entry point by the result you need.

| Goal | Start with | Result |
|---|---|---|
| [Read records and follow their links](#one-order-two-items-one-shipment) | `ocel.events()` or `ocel.objects()` | An iterator over records borrowed from the original OCEL |
| [Traverse the graph](#typed-graph-navigation) | `Query::new(&ocel)` | An Arrow batch from `collect()` |
| [Reduce the log](#building-a-sublog-filter) | `Filter::new(&ocel)` | An independent OCEL from `collect()` or `write(dir)` |

The [OCEL model](ocel.md) defines record identity and order. Run `cargo test --doc` to check the examples in this guide.

## One order, two items, one shipment

How many distinct shipments involved items contained in order `o1`?
What was the order's status at shipment?

The order contains `i1` and `i2`. It also has a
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

// The same as a query. A set of events holds each of them once.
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

Suppose the order has two recorded `contains`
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

In a [query](#typed-graph-navigation), `targets()` returns distinct objects.
The [query algebra](algebra.md) explains when this changes the answer.

## Lookups and declarations

Direct lookups by name or ID return `None` for an unknown key. A
[query](#query-validation) also checks names against the declarations.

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

`Query::new(&ocel)` borrows the OCEL. `events()` and `objects()` start at
all records of a kind. Each step leads to a new set of records, and
`collect()` runs the query and returns an Arrow batch. Nothing is read
before that.

```rust
use oceldb::{Direction, OCEL, Query};
use oceldb::path::{ObjectVar, Steps};
use oceldb::query::Log;

fn related_objects(ocel: &OCEL) -> Steps<Log<'_>, ObjectVar> {
    Query::new(ocel)
        .events()
        .links()
        .objects()
        .relations(Direction::Outgoing)
        .targets()
}
```

In `Steps<O, S>`, `O` is where the steps start and `S` is the kind of
record they lead to. `Log<'a>` borrows the OCEL. A path inside a filter
starts at its tested record and has the type `Steps<Scope, S>`. The kind
determines which steps Rust accepts next.

| From | Step | To |
|---|---|---|
| `EventVar` or `ObjectVar` | `links()` | `LinkVar` |
| `LinkVar` | `events()` | `EventVar` |
| `LinkVar` | `objects()` | `ObjectVar` |
| `ObjectVar` | `relations(Direction::Outgoing)` or `relations(Direction::Incoming)` | `RelationVar` |
| `ObjectVar` | [`reachable(max_depth, step)`](#bounded-reachability) | `ObjectVar` |
| `RelationVar` | `sources()` or `targets()` | `ObjectVar` |

Every record occurs once in a set. Two links to one object remain distinct
at `links()` and reach one object at `objects()`. For incoming relations
the current object is the recorded target, so `sources()` leads to its
predecessors.

A step leaves the previous records unchanged. Several queries can
continue from the same place without a copy.

### Scalar filters

`filter` keeps the records for which a condition is true. Its closure runs
once, while the query is built, and receives the tested record.

```rust
use oceldb::{OCEL, Query, Timestamp};
use oceldb::path::{ObjectVar, Steps};
use oceldb::query::Log;

fn created_orders(ocel: &OCEL, start: Timestamp, end: Timestamp) -> Steps<Log<'_>, ObjectVar> {
    Query::new(ocel)
        .events()
        .filter(|e| e.activity().eq("create"))
        .filter(|e| e.time().ge(start).and(e.time().lt(end)))
        .links()
        .filter(|link| link.qualifier().eq("creates"))
        .objects()
        .filter(|o| o.otype().eq("order"))
}
```

The time window includes `start` and excludes `end`. The qualifier belongs
to the link, so its filter precedes `objects()`.

| Record | Properties | Comparisons |
|---|---|---|
| Event | `id()`, `activity()` | `eq`, `is_in` |
| Event | `time()` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Event | `value(name)` | [Attribute comparisons](#attribute-filters) |
| Object | `id()`, `otype()` | `eq`, `is_in` |
| Object | `value_at(name, time)`, `values(name)` | [Attribute comparisons](#attribute-filters) |
| Link or relation | `qualifier()` | `eq`, `is_in`, `is_null`, `is_not_null` |

A property compares with a value or with another property. A time can be
moved by a `Duration`, as in `e.time() + Duration::from_secs(3600)`.

Combine conditions with `and`, `or` and `!`, as in
`filter(|e| !e.activity().eq("cancel"))`. A comparison with a missing
qualifier or attribute is unknown, and `!` does not change that. As in
SQL, false dominates `and`, true dominates `or`, and a filter keeps only
true results. For example, `r.qualifier().is_null().or(r.qualifier().eq(""))`
covers both missing and empty qualifiers. An empty list in `is_in` yields
false even for missing values.

### Shortcuts for filters and navigation

The same methods work on a query and on a [path inside a filter](#existence-predicates).
Each shortcut stands for its expanded form.

| From | Shortcut | Expanded form |
|---|---|---|
| Event or object | `with_id(id)` | `filter(\|x\| x.id().eq(id))` |
| Event | `with_activity(name)` | `filter(\|e\| e.activity().eq(name))` |
| Object | `with_otype(name)` | `filter(\|o\| o.otype().eq(name))` |
| Link or relation | `with_qualifier(q)` | `filter(\|edge\| edge.qualifier().eq(q))` |
| Link or relation | `without_qualifier()` | `filter(\|edge\| edge.qualifier().is_null())` |
| Event | `before(t)`, `after(t)` | `filter(\|e\| e.time().lt(t))`, `filter(\|e\| e.time().gt(t))` |
| Event | `during(start..end)` | `filter(\|e\| e.time().ge(start)).filter(\|e\| e.time().lt(end))` |
| Any record | `with(path)`, `without(path)` | `filter(\|v\| path(v).exists())`, `filter(\|v\| path(v).exactly(0))` |
| Event | `objects()` | `links().objects()` |
| Object | `events()` | `links().events()` |
| Object | `targets()` | `relations(Direction::Outgoing).targets()` |
| Object | `sources()` | `relations(Direction::Incoming).sources()` |

Use `objects_via(q)`, `events_via(q)`, `targets_via(q)` or `sources_via(q)`
to follow only links or relations with qualifier `q`. An empty string
matches an explicitly empty qualifier. To match a missing one, use
`without_qualifier()` on the link or relation.

Use `with_ids`, `with_activities`, `with_otypes` and `with_qualifiers` to
match any value in a list. An empty list matches nothing. All activity and
object type names must be declared. Unknown IDs are ignored.

`during` takes a Rust range of timestamps. Use `start..=end` to include
both ends, `start..` or `..end` for one bound, and `..` for all events.
`before` and `after` exclude ties. They also accept the time of another
event, from a filter around the path or [kept earlier](#retaining-roles-with-bind).

### Attribute filters

Use `e.value(name)` on events and `o.value_at(name, time)` on objects.
The time can be a `Timestamp` or the time of an event visible in the
same filter. The [history rules](#missing-values) also apply to queries.
The following query keeps payments over 100 for an order that was open at
the time of payment.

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

let payments = Query::new(&ocel)
    .events()
    .with_activity("pay")
    .filter(|e| e.value("amount").gt(100.0))
    .with(|e| {
        let orders = e.objects().with_otype("order");
        orders.filter(|o| o.value_at("status", e.time()).eq("open"))
    });
assert_eq!(payments.collect()?.num_rows(), 1);

// Without a time: orders that were closed at some point.
let closed = Query::new(&ocel)
    .objects()
    .filter(|o| o.values("status").any(|status| status.eq("closed")));
assert_eq!(closed.collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

`values(name)` covers every value the attribute ever had. `any` requires
one that satisfies the condition. `all` requires it of every value and
also holds for an object without any.

A name refers to the declarations of all activities for an event, or of
all object types for an object. If they have several types, choose one
with `oceldb::path::field`. Values keep their original types.

| OCEL type | Rust type | Explicit selector | Comparisons |
|---|---|---|---|
| Integer | `i64` | `field::integer("quantity")` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Float | `f64` | `field::float("amount")` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Boolean | `bool` | `field::boolean("approved")` | `eq`, `is_in` |
| String | `String` | `field::string("status")` | `eq`, `is_in` |
| Time | `Timestamp` | `field::time("deadline")` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |

```rust
use oceldb::{DataType, OCEL, PlanError, Query, QueryError, Timestamp, Value};
use oceldb::path::field;

let ocel = OCEL::builder()
    .event_field("pay", "amount", DataType::Float)
    .event_field("adjust", "amount", DataType::Integer)
    .event("p", "pay", Timestamp::from_unix_micros(1))
    .event_value("p", "amount", Value::Float(150.0))
    .build()?;
let events = Query::new(&ocel).events();
let mixed = events.filter(|e| e.value("amount").gt(100.0));
assert!(matches!(mixed.collect(), Err(QueryError::Plan(PlanError::AmbiguousField(_)))));

let large = events.filter(|e| e.value(field::float("amount")).gt(100.0));
assert_eq!(large.collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The comparison usually determines the Rust type. For a null test or a
comparison between two attributes, supply it where needed, as in
`e.value::<String>("note").is_null()` or
`e.value::<i64>("count").ge(e.value("minimum"))`.

| State on the current record | Comparison | `is_null()` | `is_not_null()` |
|---|---|---|---|
| Selected attribute with a value, including zero, false or empty text | Compare the value | False | True |
| Selected attribute with no value at the requested time | Unknown | True | False |
| No matching declaration on this activity or object type | Unknown | Unknown | Unknown |

### Existence predicates

Steps from the tested record of a filter build a path. `exists()` turns it
into a condition. Several records at the end of the path still keep the
tested record only once.

Use `with` or `without` when this is the entire condition. For example,
this query returns orders with a payment but no shipment.

```rust
use oceldb::{OCEL, Query};
use oceldb::path::{ObjectVar, Steps};
use oceldb::query::Log;

fn awaiting_shipment(ocel: &OCEL) -> Steps<Log<'_>, ObjectVar> {
    Query::new(ocel).objects().with_otype("order")
        .with(|order| order.events().with_activity("pay"))
        .without(|order| order.events().with_activity("ship"))
}
```

A filter on the path always speaks about the same record. In
`e.objects_via("creates").with_otype("order")` the link marked `creates`
must lead to the order. Two separate `exists()` conditions joined with
`and` could use different links.

A property needs a single record. To test the records at the end of a
path, filter them, as in
`o.events().filter(|e| e.activity().eq("pay")).exists()`. Reading
`o.events().activity()` directly is an error.

A nested filter can refer to the records of the filters around it. Here a
shipment qualifies if at least one of its orders has a strictly earlier
payment.

```rust
use oceldb::{OCEL, Query};
use oceldb::path::{EventVar, Steps};
use oceldb::query::Log;

fn shipments_paid_earlier(ocel: &OCEL) -> Steps<Log<'_>, EventVar> {
    Query::new(ocel).events().with_activity("ship").with(|ship| {
        ship.objects()
            .with_otype("order")
            .events()
            .with_activity("pay")
            .before(ship.time())
    })
}
```

The record of a filter is unknown outside of it. Using it there is an
error.

### Cardinality filters

`at_least(n)`, `at_most(n)` and `exactly(n)` count the distinct records at
the end of a path.

| Requirement | Meaning |
|---|---|
| `with(\|o\| o.events())` | At least one linked event, equivalent to `filter(\|o\| o.events().at_least(1))` |
| `without(\|o\| o.events())` | No linked events, equivalent to `filter(\|o\| o.events().exactly(0))` |
| `filter(\|o\| o.events().at_most(2))` | Zero, one or two linked events |
| `filter(\|o\| o.links().exactly(2))` | Two recorded links, even if they lead to the same event |

This order contains two items shipped together. The shipment counts once
even though both items lead to it.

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

All three return a `Condition`, which ends the path. `with` and `without`
take a path and no condition.

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().with(|o| o.events().exactly(1));
}
```

```compile_fail,E0599
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().filter(|o| o.events().exactly(1).objects());
}
```

### Bounded reachability

`reachable(max_depth, step)` leads to the objects reached by repeating
`step` from one through `max_depth` times. Each repetition starts and
ends at an object.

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
let contents = shipments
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
`reachable(3, |o| o.events_via("from").objects_via("to"))` follows up to
three transfers from a sender to a recipient.

Each object occurs once, even if several routes lead to it. Bind the start
to get distinct pairs of a start and a destination. A search can return
its own start through a cycle. At depth zero there are no results.

Rust rejects a step that ends at an event.

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().reachable(2, |o| o.events());
}
```

### Retaining roles with `bind()`

A query returns the records of its last step. Use `bind()` to keep those
of an earlier step as well. This query returns one row per payment, order
and later shipment.

```rust
use oceldb::{OCEL, Query, Timestamp};
use oceldb::path::binding;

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

Omitting `.bind("order")` yields a single pair of payment and shipment.
Keeping a link or relation distinguishes parallel ones even when all their
output columns are identical.

A text is enough to name the columns. To read a kept record in later
filters, create its name with `binding::event`, `binding::object`,
`binding::link` or `binding::relation`. It has the same properties as the
tested record of a filter. For example,
`order.value_at("status", payment.time())` reads the state of a kept order
at the time of a kept payment.

When a path revisits an event or object, use `matching(name)` to keep the
bound record or `excluding(name)` to skip it. For example,
`objects().bind(order).events().objects().excluding(order)` finds the other
objects that share an event with each starting object.

Only a query can bind a record, not a path inside a filter. Names must be
nonempty, unique and contain no dots, and a filter can only use a name
that was bound before it.

### Including attributes in Arrow results

Use `include` on an event name and `include_at` on an object name. Each
call adds a nullable column after the standard columns of the record.

This order changes state between two payments. Each row shows the status
at its own payment time, including a change at that exact instant.

```rust
use arrow_array::cast::AsArray;
use oceldb::{DataType, EffectiveTime, OCEL, Query, Timestamp, Value};
use oceldb::path::binding;
use std::collections::BTreeSet;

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

let ids = rows.column_by_name("payment.id").unwrap().as_string::<i64>();
let status = rows.column_by_name("order.status").unwrap().as_string::<i64>();
let states: BTreeSet<_> = ids.iter().zip(status).collect();
let expected = [(Some("p1"), Some("open")), (Some("p2"), Some("paid"))];
assert_eq!(states, BTreeSet::from(expected));
assert_eq!(rows.column_by_name("payment.currency").unwrap().null_count(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

`include_at` accepts a `Timestamp` or the time of an event bound earlier.
Each column name can occur once per record, including the standard columns.
If a name has several types, choose one with a
[typed selector](#attribute-filters), as in
`payment.include(field::float("amount"))`. A missing value and a record
without a matching declaration both produce an Arrow null.

| OCEL type | Arrow type |
|---|---|
| Integer | `Int64` |
| Float | `Float64` |
| Boolean | `Boolean` |
| String | `LargeUtf8` |
| Time | `Timestamp(Microsecond, UTC)` |

### Collecting an Arrow batch

`collect(&self)` returns `Result<RecordBatch, QueryError>`. Each call runs
the query again. The batch owns its buffers and can outlive the OCEL.
The entire output must fit in memory.

```rust
use oceldb::{OCEL, Query, Timestamp};

let ocel = OCEL::builder()
    .event("e1", "create", Timestamp::from_unix_micros(10))
    .object("o1", "order")
    .link("e1", "o1", Some("creates"))
    .link("e1", "o1", Some("creates"))
    .build()?;

let links = Query::new(&ocel).events().links().with_qualifier("creates");
assert_eq!(links.collect()?.num_rows(), 2);

let orders = links.objects().collect()?;
assert_eq!(orders.num_rows(), 1);
assert!(orders.column_by_name("otype").is_some());
# Ok::<(), Box<dyn std::error::Error>>(())
```

Each bound record contributes its columns in the order of the `bind` calls,
prefixed with its name and a dot. An unbound last record adds its columns
last without a prefix. Empty batches have the same schema.

| Record | Columns in order |
|---|---|
| Event | `id`, `activity`, `time` |
| Object | `id`, `otype` |
| Link | `event`, `object`, `qualifier` |
| Relation | `source`, `target`, `qualifier` |

The endpoints of links and relations are external IDs. All text uses Arrow
`LargeUtf8` so a column can hold more than 2 GiB. Only qualifiers and
included attributes are nullable. `time` has type
`Timestamp(Microsecond, UTC)`.

The rows have no particular order. Sort the Arrow batch if you need one.

### Query validation

`collect()` checks the whole query before it reads any record. If a part
does not fit the log, it returns `QueryError::Plan` with a `PlanError`.
These errors do not depend on the records in the log. If Arrow cannot build
the result, the error is `QueryError::Arrow`.

| `PlanError` | Cause |
|---|---|
| `UnknownActivity`, `UnknownOType` | The log does not declare the name. |
| `UnknownField` | No activity, or no object type, declares the attribute. |
| `AmbiguousField` | The attribute has several types and none was chosen. |
| `FieldTypeMismatch` | The attribute is never declared with the requested type. |
| `Invalid` | Steps, conditions or names do not fit together. The text says why. |

An unknown ID or qualifier is no error and matches no records. At most 64
filters, repeated steps and bound records can surround a condition.

## Building a sublog filter

A `Filter` reduces a log to the part that matters for an analysis. The
result is an independent OCEL, not a table.

```rust
use oceldb::{Filter, OCEL, Timestamp};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .object("o1", "order")
    .object("o2", "order")
    .object("i1", "item")
    .event("e1", "pay", t(10))
    .event("e2", "ship", t(20))
    .event("e3", "print label", t(20))
    .event("e4", "create", t(30))
    .link("e1", "o1", None)
    .link("e2", "o1", None)
    .link("e2", "i1", None)
    .link("e3", "i1", None)
    .link("e4", "o2", None)
    .build()?;

let paid = Filter::new(&ocel)
    .remove_activities(["print label"])
    .remove_objects(|o| {
        let payments = o.events().with_activity("pay");
        o.otype().eq("order").and(!payments.exists())
    })
    .collect()?;

let ids: Vec<_> = paid.events().map(|e| e.id()).collect();
assert_eq!(ids, ["e1", "e2"]);
assert!(paid.object("o2").is_none());
# Ok::<(), Box<dyn std::error::Error>>(())
```

| Rule | Effect |
|---|---|
| `keep_events(c)`, `remove_events(c)` | Keep or remove events. The links of removed events disappear. |
| `keep_objects(c)`, `remove_objects(c)` | Keep or remove objects. The links and relations of removed objects disappear. |
| `keep_links(c)`, `remove_links(c)` | Keep or remove links between events and objects. |
| `keep_relations(c)`, `remove_relations(c)` | Keep or remove relations between objects. |

`c` is a closure that returns a condition, as in the
[`filter`](#scalar-filters) of a query. All properties, paths and counts
work in the same way. A record whose condition is unknown is neither kept
by `keep_…` nor removed by `remove_…`.

| Shortcut | Expanded form |
|---|---|
| `keep_activities(names)`, `remove_activities(names)` | `keep_events(\|e\| e.activity().is_in(names))`, `remove_events(…)` |
| `keep_otypes(names)`, `remove_otypes(names)` | `keep_objects(\|o\| o.otype().is_in(names))`, `remove_objects(…)` |
| `during(range)` | `keep_events(\|e\| e.during(range).exists())` |

The rules apply in the order in which they are written, and each one only
sees what the rules before it have left. For example, a rule that counts
the events of an order after `during` only counts those in that range.

After the last rule, all loose records are removed. These are events
without a link, and objects without a link or a relation. This includes
records that were loose from the start.

Use `collect()` for a temporary store or `write(dir)` for a new directory
that `OCEL::open` can open again. The remaining records keep their IDs,
values, order and full object histories. All activities, object types and
fields stay declared. The result can outlive the input and can be queried
or filtered again.

A condition that does not fit the log returns `FilterError::Plan` with the
same [`PlanError`](#query-validation) as in a query. If the store cannot be
written, the result is `FilterError::Build`.
