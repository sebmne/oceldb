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
use oceldb::{DataType, Direction, EffectiveTime, OCEL, Timestamp, Value};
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
# Ok::<(), Box<dyn std::error::Error>>(())
```

**Target API · planned.** The same query uses a reusable selection. The
projection to events takes care of deduplication. The `?` reports any
selection or execution error when the caller asks for a count.

```rust,ignore
let order = ocel.object("o1").unwrap();
let shipments = order
    .relations(Direction::Outgoing)
    .with_qualifier("contains")
    .targets()
    .with_otype("item")
    .events()
    .with_activity("ship");

assert_eq!(shipments.count().await?, 1);
for shipment in shipments.collect().await? {
    assert_eq!(shipment.id(), "e3");
    let status = order.value_at("status", shipment.time())?;
    assert_eq!(status, Some(Value::String("open")));
}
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

In the [planned selection API](#selections-and-navigation), `targets()`
already returns distinct objects. The [query algebra](algebra.md) explains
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

## Changes still planned

| Operation | Today | Target |
|---|---|---|
| `events()`, `objects()`, `links()`, `relations(direction)`, `fields()` | Iterators | Reusable selections with explicit execution |
| `Direction` | `Outgoing`, `Incoming` | Also `Both` |

The sections below describe the **target contract**. Examples illustrate
the intended calls. Exact type signatures may still change.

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
