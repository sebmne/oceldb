# Rust API

This document describes the public API of the `oceldb` crate, version 0.12:
how to create a log, read its records, query it, reduce it, and exchange it
with other tools. For the signature of every item, run
`cargo doc --all-features --no-deps --open`.

Two other documents cover what lies beneath the API.
[Mathematical foundations](foundations.md) defines what a log is and what
queries and filters mean. [Storage format](storage.md) specifies the files.

- [Overview](#overview)
- [Create a log](#create-a-log)
- [Read records](#read-records)
- [Query a log](#query-a-log)
- [Reduce a log](#reduce-a-log)
- [Import and export files](#import-and-export-files)
- [Errors](#errors)
- [Limits and concurrency](#limits-and-concurrency)

All Rust examples on this page are compiled and run as tests of the crate.

## Overview

An `OCEL` is an immutable object-centric event log. It contains the
following records.

| Record | Rust type | Contents |
|---|---|---|
| Event | `Event` | An ID, an activity, a time, and at most one value per field of its activity |
| Object | `Object` | An ID, an object type, and a history of values for each field of its type |
| Link | `Link` | An event, an object, and an optional qualifier |
| Relation | `Relation` | A source object, a target object, and an optional qualifier |
| Activity | `Activity` | A name and the fields that its events can have |
| Object type | `OType` | A name and the fields that its objects can have |
| Field | `Field` | A name and a data type, declared on one activity or object type |

OCEL 2.0 calls a link an event-to-object relationship (E2O), a relation an
object-to-object relationship (O2O), and a field an attribute.

There are three ways to work with a log.

| Task | Start with | Result |
|---|---|---|
| Visit records one at a time | `ocel.events()`, `ocel.object(id)` | Handles that borrow the log |
| Find records that satisfy conditions | `Query::new(&ocel)` | An Arrow `RecordBatch` |
| Keep the part of a log that matters | `Filter::new(&ocel)` | A new `OCEL` |

The example builds a log of two orders and uses each of them.

```rust
use oceldb::{DataType, EffectiveTime, Filter, OCEL, Query, Timestamp, Value};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .object_field("order", "status", DataType::String)
    .object("o1", "order")
    .object("o2", "order")
    .object("i1", "item")
    .relation("o1", "i1", Some("contains"))
    .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
    .object_value("o1", "status", t(20), Value::String("paid"))
    .event("e1", "pay", t(20))
    .event("e2", "ship", t(30))
    .event("e3", "cancel", t(40))
    .link("e1", "o1", None)
    .link("e2", "i1", Some("shipped item"))
    .link("e3", "o2", None)
    .build()?;

// Visit records: the status of the order when it was paid.
let payment = ocel.event("e1").expect("added above");
let order = payment.links().next().expect("one link").object();
assert_eq!(order.value_at("status", payment.time())?, Some(Value::String("paid")));

// Find records: orders with a shipped item.
let shipped = Query::new(&ocel)
    .objects()
    .with_otype("order")
    .with(|order| order.targets_via("contains").events().with_activity("ship"))
    .collect()?;
assert_eq!(shipped.num_rows(), 1);

// Reduce the log: only what is left without cancellations.
let kept = Filter::new(&ocel)
    .remove(|log| log.events().with_activity("cancel"))
    .collect()?;
assert_eq!(kept.events().len(), 2);
assert!(kept.object("o2").is_none());
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Create a log

| Source | Call | Store |
|---|---|---|
| An exchange file | `OCEL::read(path)` | Temporary |
| An exchange file, with options and a report | `OCEL::importer().import(path)` | Temporary |
| An exchange file, to keep | `OCEL::importer().import_to(path, dir)` | At `dir` |
| Records from your program | `OCEL::builder()`, then `build()` | Temporary |
| Records from your program, to keep | `OCEL::builder()`, then `write(dir)` | At `dir` |
| A store that oceldb wrote | `OCEL::open(dir)` | At `dir` |

Every log is backed by a store, which is a directory of files. A temporary
store lies in the temporary directory of the system and is deleted when the
last clone of the log is dropped. For a permanent store, the parent of `dir`
must exist and `dir` itself must not.

[Import and export files](#import-and-export-files) describes the exchange
formats and the options of the importer.

### Build a log from records

`OCEL::builder()` returns an `OCELBuilder`. Each method takes the builder and
returns it, so calls can be chained or reassigned in a loop. Records can be
added in any order. A link can come before its event and its object.

| Method | Adds |
|---|---|
| `activity(name)`, `otype(name)` | A declaration without fields or records |
| `event_field(activity, name, data_type)` | A field of an activity |
| `object_field(otype, name, data_type)` | A field of an object type |
| `event(id, activity, time)` | An event |
| `object(id, otype)` | An object |
| `link(event, object, qualifier)` | A link |
| `relation(source, target, qualifier)` | A directed relation |
| `event_value(event, name, value)` | The value of an event for a field |
| `object_value(object, name, time, value)` | A value of an object from a time on |
| `memory_limit(bytes)` | See [Memory and disk space](#memory-and-disk-space) |

The builder follows these rules.

- An event declares its activity, and an object its type. Fields must be
  declared explicitly before `build()` or `write()`. Repeating a declaration
  has no effect.
- IDs are unique among events and unique among objects. An event and an object
  can have the same ID.
- Each call of `link` or `relation` adds one record, even if another one has
  the same ends and qualifier.
- An event has at most one value per field. An object can have any number,
  also at the same time.
- `None` as a qualifier means that there is none. It differs from `Some("")`.

`build()` and `write(dir)` check the whole input and return the first
[`BuildError`](#errors) they find. This need not be the first invalid call. A
failed `write` leaves nothing at `dir`.

```rust
use oceldb::{BuildError, OCEL, Timestamp};

let mut builder = OCEL::builder();
for (id, time) in [("e1", 10), ("e2", 20)] {
    builder = builder.event(id, "pay", Timestamp::from_unix_micros(time));
}
let result = builder.link("e2", "o1", None).build();
assert!(matches!(result, Err(BuildError::UnknownId(id)) if id == "o1"));
```

### Keep and reopen a store

```rust
use oceldb::OCEL;

let parent = tempfile::tempdir()?;
let dir = parent.path().join("orders.oceldb");
OCEL::builder().object("o1", "order").write(&dir)?;

let ocel = OCEL::open(&dir)?;
assert_eq!(ocel.objects().len(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

`open` maps the files and only reads the texts, to check them once. This takes
less than a second per gigabyte of text if the files are in memory. The other
columns are read when they are needed.

> [!WARNING]
> Open only complete stores that a compatible version of oceldb wrote and that
> nobody has modified. `open` does not detect every damaged file, and reading one
> can give wrong answers or cause a panic. Do not change the files while a log
> uses them, because this can cause undefined behavior.
> [Storage format](storage.md#validation) lists the checks.

A store can be read by versions of oceldb that use the same format version.
Keep the exchange file if you need to move to another format version.

### Memory and disk space

Building a log sorts its records. `memory_limit(bytes)` on the builder or the
importer sets how much memory the buffers for rows and strings can use before
they move to temporary files. The default is 1 GiB and the minimum 1 MiB. Set
it before you add records. The resulting log does not depend on the limit.

The limit does not cover names, field declarations and qualifiers, which stay
in memory, nor parsers and mapped files. Allow disk space in the temporary
directory for the sorted runs, in addition to the store itself.

## Read records

### Look up and iterate

| Expression | Returns |
|---|---|
| `ocel.event(id)`, `ocel.object(id)` | `Option<Event>`, `Option<Object>` |
| `ocel.activity(name)`, `ocel.otype(name)` | `Option<Activity>`, `Option<OType>` |
| `ocel.events()` | All events by time |
| `ocel.objects()` | All objects, grouped by type |
| `ocel.activities()`, `ocel.otypes()` | All declarations in the order in which the builder first saw them |
| `activity.events()`, `otype.objects()` | The records of one activity or type |
| `activity.fields()`, `otype.fields()` | Its fields in declaration order |
| `activity.field(name)`, `otype.field(name)` | `Option<Field>` |
| `event.links()` | The links of an event in insertion order |
| `object.links()` | The links of an object by the time of the event |
| `object.trace()` | The events of an object by time, each of them once |
| `object.relations(direction)` | The relations of an object as `Direction::Outgoing` or `Direction::Incoming` |

Ties keep the order in which the records were added. This holds for events
with the same time and for objects of the same type. Incoming relations are
ordered by their source as in `ocel.objects()`, then by insertion.

All iterators except `trace()` know their length. `events()` and `objects()` also skip in
constant time with `nth(n)`. `index()` of an event, object, activity or object
type returns its position in the sequence of the log, counted from zero. For
activities and types, it can be the place in a list with one entry for each.

A record offers the following properties.

| Record | Methods |
|---|---|
| `Event` | `id()`, `time()`, `activity()`, `value(field)`, `values()` |
| `Object` | `id()`, `otype()`, `value_at(field, time)`, `values_at(time)`, `history(field)` |
| `Link` | `event()`, `object()`, `qualifier()` |
| `Relation` | `source()`, `target()`, `qualifier()` |
| `Activity`, `OType` | `name()` |
| `Field` | `name()`, `data_type()` |

### Identity of records

`Event`, `Object`, `Link`, `Relation`, `Activity`, `OType` and `Field` are
handles. They are `Copy`, borrow the log, and implement `Eq` and `Hash`. Two
handles are equal if they refer to the same record of the same log. Clones of
an `OCEL` are the same log. Opening a directory twice gives two logs whose
handles are never equal. Compare IDs across logs.

Links and relations are records of their own. If an object is linked to an
event twice, the iterator returns two links. Collect the objects into a set
to count each once.

```rust
use oceldb::{OCEL, Timestamp};
use std::collections::HashSet;

let ocel = OCEL::builder()
    .object("i1", "item")
    .event("e1", "ship", Timestamp::from_unix_micros(0))
    .link("e1", "i1", Some("shipped item"))
    .link("e1", "i1", Some("sample"))
    .build()?;

let event = ocel.event("e1").expect("added above");
assert_eq!(event.links().len(), 2);
let objects: HashSet<_> = event.links().map(|link| link.object()).collect();
assert_eq!(objects.len(), 1);
# Ok::<(), oceldb::BuildError>(())
```

### Read values

An event has a single value per field. The values of an object change over
time, so a read needs an instant.

| Call | Returns |
|---|---|
| `event.value(field)` | The value of the event |
| `event.values()` | Each field that has a value, with the value |
| `object.value_at(field, time)` | The last value that took effect at or before `time` |
| `object.values_at(time)` | Each field that has a value at `time`, with the value |
| `object.history(field)` | All values with the time from which each applies |

If several values of an object take effect at the same time, `value_at`
returns the one added last. `history` returns all of them.

`value`, `value_at` and `history` accept the name of a field or a `Field`.
Passing a `Field` avoids the lookup of the name, which helps when you read one
field of many records. The result separates a missing value from a mistake.

| Case | `value`, `value_at` | `history` |
|---|---|---|
| The record has a value | `Ok(Some(value))` | The values |
| The field is declared, but there is no value, or none yet at `time` | `Ok(None)` | Empty, or later values |
| The activity or type declares no field of this name | `Err(FieldError::Undeclared(name))` | The same |
| The `Field` belongs to another activity or type | `Err(FieldError::WrongOwner(name))` | The same |
| The `Field` belongs to another log | `Err(FieldError::OtherLog)` | The same |

```rust
use oceldb::{DataType, EffectiveTime, FieldError, OCEL, Timestamp, Value};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .object_field("order", "status", DataType::String)
    .object("o1", "order")
    .object_value("o1", "status", t(20), Value::String("paid"))
    .object_value("o1", "status", t(20), Value::String("refunded"))
    .build()?;

let order = ocel.object("o1").expect("added above");
assert_eq!(order.value_at("status", t(19))?, None);
assert_eq!(order.value_at("status", t(20))?, Some(Value::String("refunded")));
assert!(matches!(order.value_at("state", t(20)), Err(FieldError::Undeclared(_))));

let first = order.history("status")?.next();
assert_eq!(first, Some((EffectiveTime::At(t(20)), Value::String("paid"))));
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Data types and time

| `DataType` | `Value` | Contents |
|---|---|---|
| `Integer` | `Value::Integer(i64)` | A 64-bit signed integer |
| `Float` | `Value::Float(f64)` | A 64-bit floating-point number |
| `Boolean` | `Value::Boolean(bool)` | True or false |
| `String` | `Value::String(&str)` | UTF-8 text that borrows the log |
| `Time` | `Value::Time(Timestamp)` | An instant |

A `Timestamp` counts microseconds since 1970-01-01T00:00:00Z as an `i64`.
Create one with `Timestamp::from_unix_micros` and read it with
`as_unix_micros`. It prints as RFC 3339 in UTC.

An `EffectiveTime` says from when a value of an object applies. It is either
`At(timestamp)`, which includes the instant itself, or `Initial`, which lies
before every timestamp. The builder accepts a `Timestamp` in its place.

### Print a log

`OCEL`, `Events`, `Objects`, `Activities` and `OTypes` implement `Display` and
print as tables. Tables of events and objects show the first and the last five
rows and read no others. Lines are at most 140 characters wide unless the
format string sets another width, as in `{ocel:100}`.

## Query a log

A query starts at all events or all objects. Each step leads to a new set of
records, and `collect()` returns the last set as an Arrow batch. Nothing is
read before `collect()`.

```rust
use oceldb::{OCEL, Query, Timestamp};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .object("o1", "order")
    .object("i1", "item")
    .object("i2", "item")
    .event("e1", "create", t(10))
    .event("e2", "ship", t(20))
    .link("e1", "o1", Some("created"))
    .link("e1", "i1", None)
    .link("e2", "i1", None)
    .link("e2", "i2", None)
    .build()?;

let items = Query::new(&ocel)
    .events()
    .filter(|event| event.activity().eq("ship"))
    .links()
    .objects()
    .filter(|object| object.otype().eq("item"))
    .collect()?;
assert_eq!(items.num_rows(), 2);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The steps are values of the type `Steps<O, S>` from the module
`oceldb::expr`. `O` is where the steps start: `query::Log` for a query,
`filter::Left` for a rule of a filter, `expr::Tested` for the record that a filter
tests, `expr::AtMostOne` for an event of its trace and `expr::Scope` for the sets
that a path from there leads to. `S` is the kind of record they lead to:
`EventVar`, `ObjectVar`, `LinkVar`, `RelationVar` or `PairVar`. The compiler
rejects a step that the kind does not have, and a property of a set. Each method
returns new steps and leaves the old ones unchanged, so several queries can share
a beginning.

### Steps

| From | Method | To |
|---|---|---|
| Events | `links()` | Their links |
| Objects | `links()` | Their links |
| Objects | `relations(Direction::Outgoing)` | The relations that start at them |
| Objects | `relations(Direction::Incoming)` | The relations that lead to them |
| Links | `events()`, `objects()` | The events or objects at their ends |
| Relations | `sources()`, `targets()` | The objects at their ends |
| Objects | `reachable(max_depth, step)` | See [Repeated steps](#repeated-steps) |
| Objects | `traces()` | See [Traces](#traces) |
| Any | `filter(condition)` | Those for which the condition is true |

The result of a step is a set. A record that several others lead to occurs
once. Two links between the same event and object are different records, so
both occur after `links()`, while `links().objects()` returns their object
once.

### Conditions

`filter` takes a closure that receives the tested record and returns a
`Condition`. The closure runs once, when the query is written.

| Record | Property | Comparisons |
|---|---|---|
| Event, object | `id()` | `eq`, `is_in` |
| Event | `activity()` | `eq`, `is_in` |
| Event | `time()` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| Object | `otype()` | `eq`, `is_in` |
| Link, relation | `qualifier()` | `eq`, `is_in`, `is_null`, `is_not_null` |
| Event | `value(field)` | By type, see [Fields in conditions](#fields-in-conditions) |
| Object | `value_at(field, time)`, `values(field)` | By type, see [Fields in conditions](#fields-in-conditions) |

A link, a relation and a pair also have records of their own. Each of these is a
single record, so its properties follow directly, as in
`link.object().otype().eq("item")`.

| Record | Property | Result |
|---|---|---|
| Link | `event()`, `object()` | The event or object at this end |
| Relation | `source()`, `target()` | The object at this end |
| Pair | `object()`, `source()`, `target()` | The object, the first or the second event, see [Traces](#traces) |
| Object | `trace()` | Its trace, see [Traces](#traces) |
| Trace of an object | `first()`, `last()`, `nth(n)` | At most one event |

The names tell one record from several. A tested link has an `object()`, while
`links()` lead to `objects()`. In the same way, a tested object has a `trace()` and
`objects()` have `traces()`. The other form does not compile.

The other side of a comparison is a value or another property. A
`std::time::Duration` can be added to a time or subtracted from it, as in
`event.time() + Duration::from_secs(3600)`.

Combine conditions with `and`, `or` and `!`.

```rust
use oceldb::{OCEL, Query, Timestamp};
use oceldb::expr::{EventVar, Steps};
use oceldb::query::Log;

fn changes_between(ocel: &OCEL, start: Timestamp, end: Timestamp) -> Steps<Log<'_>, EventVar> {
    Query::new(ocel)
        .events()
        .filter(|e| e.time().ge(start).and(e.time().lt(end)))
        .filter(|e| !e.activity().is_in(["print label", "send reminder"]))
}
```

### Missing values in conditions

A condition is true, false or unknown, as in SQL. A filter keeps a record only
if its condition is true.

- A comparison with a missing qualifier or value is unknown.
- `!` turns true into false and false into true. Unknown stays unknown.
- `and` is false if one side is false. `or` is true if one side is true.
  Otherwise an unknown side makes the result unknown.
- `is_null()` is true for a missing value and false for a present one. Empty
  text, zero and false are present.
- If the activity or type of the record does not declare the field, every
  comparison is unknown, and so are `is_null()` and `is_not_null()`.
- The same holds for `first()`, `last()` or `nth(n)` of a trace that has no such
  event.
- `is_in` with an empty list is always false.

For example, `!link.qualifier().eq("sample")` does not keep links without a
qualifier. Add `.or(link.qualifier().is_null())` to keep them.

### Fields in conditions

| Expression | Value |
|---|---|
| `event.value(field)` | The value of the event |
| `object.value_at(field, time)` | The value of the object at a time, which can be that of an event |
| `object.values(field).any(condition)` | True if the condition is true for one value the object ever had |
| `object.values(field).all(condition)` | True if the condition is true for each value the object ever had, or if it has none. Unknown if its type does not declare the field |

`field` is a name or a selector from the module `oceldb::expr::field`. A name
refers to the declarations of all activities or of all object types. If they
do not have the same data type, the query fails with
`PlanError::AmbiguousField`, and a selector has to choose one. Declarations of
other types then count as if they did not exist. Values are never converted.

| Selector | Rust type | Comparisons |
|---|---|---|
| `field::integer(name)` | `i64` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| `field::float(name)` | `f64` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| `field::time(name)` | `Timestamp` | `eq`, `is_in`, `lt`, `le`, `gt`, `ge` |
| `field::string(name)` | `String` | `eq`, `is_in` |
| `field::boolean(name)` | `bool` | `eq`, `is_in` |

All of them also have `is_null` and `is_not_null`. The compiler infers the
type from the value on the other side, so an integer literal does not compare
with a float field. Write `100.0`. If there is no value to infer it from, name
the type, as in `event.value::<String>("note").is_null()`.

```rust
use oceldb::{DataType, EffectiveTime, OCEL, PlanError, Query, QueryError, Timestamp, Value};
use oceldb::expr::field;

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .event_field("pay", "amount", DataType::Float)
    .event_field("count", "amount", DataType::Integer)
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

// Payments over 100 for an order that was open at that time.
let payments = Query::new(&ocel)
    .events()
    .filter(|e| e.value(field::float("amount")).gt(100.0))
    .with(|e| e.objects().filter(|o| o.value_at("status", e.time()).eq("open")))
    .collect()?;
assert_eq!(payments.num_rows(), 1);

// Two activities declare the field with different types.
let result = Query::new(&ocel).events().filter(|e| e.value("amount").gt(100.0)).collect();
assert!(matches!(result, Err(QueryError::Plan(PlanError::AmbiguousField(_)))));
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Paths in conditions

The tested record has the same steps as a query. They form a path, and
counting the distinct records at its end gives a condition.

| Condition | True if the path leads to |
|---|---|
| `path.exists()` | At least one record |
| `path.at_least(n)` | `n` records or more |
| `path.at_most(n)` | `n` records or fewer, including none |
| `path.exactly(n)` | `n` records |

These conditions are never unknown.

```rust
use oceldb::{OCEL, Query, Timestamp};

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .object("o1", "order")
    .object("o2", "order")
    .event("p1", "pay", t(10))
    .event("s1", "ship", t(20))
    .event("s2", "ship", t(30))
    .event("p2", "pay", t(40))
    .link("p1", "o1", None)
    .link("s1", "o1", None)
    .link("s2", "o2", None)
    .link("p2", "o2", None)
    .build()?;

// Orders with exactly one payment.
let orders = Query::new(&ocel).objects().filter(|o| {
    let payments = o.events().filter(|e| e.activity().eq("pay"));
    payments.exactly(1)
});
assert_eq!(orders.collect()?.num_rows(), 2);

// Shipments of an order that was paid before.
let shipments = Query::new(&ocel).events().with_activity("ship").filter(|ship| {
    let payments = ship.objects().events().with_activity("pay");
    payments.filter(|pay| pay.time().lt(ship.time())).exists()
});
assert_eq!(shipments.collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

A condition can read the records of the filters around it, such as `ship` in
the example. Two rules apply.

- Only a single record has properties: the tested one, those that belong to
  a tested link, relation or pair, and the `first()`, `last()` or `nth(n)` event of a
  tested object's trace. Any other step leads to a set, which has none. To test
  its records, filter the path. `o.events().activity()` does not compile, while
  `o.events().filter(|e| e.activity().eq("pay")).exists()` does.
- Each path is independent of the others. Conditions on the same record belong
  into one path. `o.events().with_activity("pay").after(t)` asks for a payment
  after `t`. Two paths joined with `and` could find two different events.

### Repeated steps

`reachable(max_depth, step)` repeats a path between objects. It returns every
object that at least one and at most `max_depth` repetitions reach. Pass
`usize::MAX` to repeat until nothing new is found.

```rust
use oceldb::{OCEL, Query};

let ocel = OCEL::builder()
    .object("s1", "shipment")
    .object("b1", "box")
    .object("i1", "item")
    .relation("s1", "b1", Some("contains"))
    .relation("b1", "i1", Some("contains"))
    .build()?;

let shipments = Query::new(&ocel).objects().with_otype("shipment");
let contents = shipments.reachable(2, |o| o.targets_via("contains"));
assert_eq!(contents.collect()?.num_rows(), 2);
assert_eq!(contents.with_otype("item").collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

- A start is part of the result only if a cycle leads back to it, or if another
  start reaches it.
- A filter inside the step applies to every repetition. With
  `|o| o.targets_via("contains").with_otype("item")` the search above would end
  before the box and find nothing.
- The step can cross events, as in
  `|o| o.events_via("from").objects_via("to")`.

The compiler rejects a step that does not end at objects.

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().reachable(2, |o| o.events());
}
```

### Traces

The trace of an object is the sequence of its events in the order of
`ocel.events()`. Each event occurs once, however many links it has to the
object. Two events that are next to each other in the trace follow each other
directly for this object. `object.trace()` iterates over the trace of a single
object, from either end. In a query, `objects.traces()` stands for the traces of
all objects, one for each. A tested object `o` has a single `o.trace()`. The same
steps start at both.

| Method | Leads to |
|---|---|
| `first()`, `last()` | The first or last event of each trace |
| `nth(n)` | The event at place `n` of each trace, counted from zero. A shorter trace leads to no event |
| `pairs()` | All pairs of events that follow each other directly |

In the trace of a tested object, `first()`, `last()` and `nth(n)` lead to at most one
event. A condition can compare its properties, as in
`o.trace().last().activity().eq("pay")`. If there is no such event, only this
comparison is [unknown](#missing-values-in-conditions). `exists()` tells whether there
is one, and all steps of a set lead on from it.

`filter(condition)` first removes events from each trace. All four steps then
only see the events that are left, so `pairs()` leads from an arrival to the
start that comes after it even if there is a reminder in between. This does not
change the log, and other steps still see all events.

Three short forms of it cut the traces at a time. They find the place of the time
without a look at every event. The trace of a single object has them as well.

| Method | Keeps the events of each trace |
|---|---|
| `before(time)` | Before this time, which is excluded |
| `after(time)` | After this time, which is excluded |
| `during(range)` | In a Rust range, such as `start..end` without the end or `start..=end` with it |

A pair consists of an object and two events. `objects()`, `sources()` and
`targets()` lead from pairs to the object, the first and the second event. The
query goes on from there as from any other objects or events. In a filter, the
tested pair has one `object()`, `source()` and `target()`, whose properties a
condition can compare.

```rust
use std::time::Duration;
use oceldb::{OCEL, Query, Timestamp};

let hour = |h: i64| Timestamp::from_unix_micros(h * 3_600_000_000);
let ocel = OCEL::builder()
    .object("o1", "order")
    .object("o2", "order")
    .event("e1", "confirm", hour(0))
    .event("e2", "pay", hour(1))
    .event("e3", "confirm", hour(2))
    .event("e4", "remind", hour(50))
    .event("e5", "pay", hour(51))
    .link("e1", "o1", None)
    .link("e2", "o1", None)
    .link("e3", "o2", None)
    .link("e4", "o2", None)
    .link("e5", "o2", None)
    .build()?;
let orders = Query::new(&ocel).objects().with_otype("order");

// Orders that were paid directly after the confirmation, and at any time after it.
let directly = orders.filter(|o| o.directly_follows("confirm", "pay"));
assert_eq!(directly.collect()?.num_rows(), 1);
let eventually = orders.filter(|o| o.eventually_follows("confirm", "pay"));
assert_eq!(eventually.collect()?.num_rows(), 2);

// Orders that had to wait for more than a day after the confirmation.
let day = Duration::from_secs(24 * 60 * 60);
let pairs = orders.traces().pairs();
let slow = pairs.filter(|p| p.target().time().gt(p.source().time() + day));
let confirmed = slow.filter(|p| p.source().activity().eq("confirm"));
assert_eq!(confirmed.objects().collect()?.num_rows(), 1);

// The last event of each order is a payment.
let ends = orders.traces().last();
assert_eq!(ends.with_activity("pay").collect()?.num_rows(), 2);
let paid = orders.filter(|o| o.trace().last().activity().eq("pay"));
assert_eq!(paid.collect()?.num_rows(), 2);

// From each confirmation to the payment that comes next, without the reminders.
let payments = orders.traces().filter(|e| e.activity().is_in(["confirm", "pay"]));
assert_eq!(payments.pairs().collect()?.num_rows(), 2);

// The last event of each order before hour 51.
let latest = orders.traces().before(hour(51)).last();
assert_eq!(latest.with_activity("remind").collect()?.num_rows(), 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

- Events with the same time follow each other in the order in which they were
  added. `eventually_follows` uses this order as well, so it is true whenever
  `directly_follows` is. A comparison of times misses such events.
- `pairs.objects()` leads only to the object whose trace contains the pair, while
  `pairs.targets().objects()` leads to all objects of the second event.
- The condition or time of a trace can come from the records around it, as in
  every other path. `e.objects().traces().before(e.time()).last()` leads from a
  tested event `e` to the last event of each object at an earlier time.
- A pair belongs to one object. If two objects go from one event to the same
  next event, there are two pairs.
- A pair is no record of the log, so a rule of a [filter](#reduce-a-log) cannot
  select pairs. It can select objects or events by them.

`ocel.directly_follows_graph()` counts the pairs of each object type by their
activities and returns a `RecordBatch`.

| Column | Type | Content |
|---|---|---|
| `otype` | `LargeUtf8` | The type of the objects |
| `source` | `LargeUtf8` | The first activity, or null where traces start |
| `target` | `LargeUtf8` | The activity directly after it, or null where traces end |
| `count` | `Int64` | How many times this happens in all traces together |

The rows are sorted by object type, source and target, each in the order of the
declarations. For the graph of a part of the log, [reduce the
log](#reduce-a-log) first.

### Keep earlier records

A query returns the records of its last step. `bind(name)` also keeps those of
an earlier one. The result then has one row for each distinct combination of
the kept records and the last record.

To read a kept record in a later filter, create its name with
`binding::event`, `binding::object`, `binding::link` or `binding::relation`
from the module `oceldb::expr::binding`. It has the same properties as the
tested record of a filter. A plain text such as `"order"` is enough if you only
need the columns.

```rust
use arrow_array::cast::AsArray;
use oceldb::{DataType, EffectiveTime, OCEL, Query, Timestamp, Value};
use oceldb::expr::binding;

let t = Timestamp::from_unix_micros;
let ocel = OCEL::builder()
    .event_field("pay", "amount", DataType::Float)
    .object_field("order", "status", DataType::String)
    .object("o1", "order")
    .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
    .object_value("o1", "status", t(20), Value::String("shipped"))
    .event("p1", "pay", t(10))
    .event_value("p1", "amount", Value::Float(120.0))
    .event("s1", "ship", t(20))
    .link("p1", "o1", None)
    .link("s1", "o1", None)
    .build()?;

let payment = binding::event("payment");
let order = binding::object("order");
let rows = Query::new(&ocel)
    .events()
    .with_activity("pay")
    .bind(payment.include("amount"))
    .objects()
    .bind(order.include_at("status", payment.time()))
    .events()
    .after(payment.time())
    .bind("later")
    .collect()?;

let schema = rows.schema();
let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
assert_eq!(names, [
    "payment.id", "payment.activity", "payment.time", "payment.amount",
    "order.id", "order.otype", "order.status",
    "later.id", "later.activity", "later.time",
]);
assert_eq!(rows.num_rows(), 1);
let status = rows.column_by_name("order.status").expect("included above");
assert_eq!(status.as_string::<i64>().value(0), "open");
# Ok::<(), Box<dyn std::error::Error>>(())
```

| Method | Effect |
|---|---|
| `binding.include(field)` | Adds the value of an event as a column |
| `binding.include_at(field, time)` | Adds the value of an object at a time as a column. The time can be that of an event kept earlier |
| `steps.matching(binding)` | Keeps only the event or object that was kept under this name |
| `steps.excluding(binding)` | Leaves out the event or object that was kept under this name |

A name must be unique, must not be empty and must not contain a dot. Only
queries can keep records. Paths inside a condition cannot.

### Results

`collect()` returns an `arrow_array::RecordBatch`, which the crate re-exports
as `oceldb::query::RecordBatch`. It owns its data and can outlive the log. The
whole result must fit in memory. Each call runs the query again.

| Record | Columns |
|---|---|
| Event | `id`, `activity`, `time` |
| Object | `id`, `otype` |
| Link | `event`, `object`, `qualifier` |
| Relation | `source`, `target`, `qualifier` |
| Pair | `object.id`, `object.otype`, `source.id`, `source.activity`, `source.time`, `target.id`, `target.activity`, `target.time` |

`event`, `object`, `source` and `target` contain IDs. The columns of a kept
record start with its name and a dot, in the order of the `bind` calls. The
last record follows without a prefix, unless it is kept itself. The columns do
not depend on the rows, so an empty result has them as well.

| oceldb | Arrow |
|---|---|
| IDs, names, qualifiers, `String` | `LargeUtf8` |
| Event times, `Time` | `Timestamp(Microsecond, "UTC")` |
| `Integer` | `Int64` |
| `Float` | `Float64` |
| `Boolean` | `Boolean` |

Only qualifiers and included fields can be null. A field is null if the value
is missing or if the record does not declare the field.

The order of the rows is unspecified and can change between versions. Sort the
batch if you need an order.

### Shortcuts

Each shortcut stands for the expression beside it and works in queries and in
paths. `v` is the tested record.

| On | Shortcut | Stands for |
|---|---|---|
| Any | `with(path)` | `filter(\|v\| path(v).exists())` |
| Any | `without(path)` | `filter(\|v\| path(v).exactly(0))` |
| Events, objects | `with_id(id)`, `with_ids(ids)` | `filter(\|v\| v.id().eq(id))`, `is_in(ids)` |
| Events | `with_activity(name)`, `with_activities(names)` | `filter(\|v\| v.activity().eq(name))`, `is_in(names)` |
| Objects | `with_otype(name)`, `with_otypes(names)` | `filter(\|v\| v.otype().eq(name))`, `is_in(names)` |
| Links, relations | `with_qualifier(q)`, `with_qualifiers(qs)` | `filter(\|v\| v.qualifier().eq(q))`, `is_in(qs)` |
| Links, relations | `without_qualifier()` | `filter(\|v\| v.qualifier().is_null())` |
| Events | `before(time)`, `after(time)` | `filter(\|v\| v.time().lt(time))`, `gt(time)` |
| Events | `during(range)` | Comparisons with both ends of a Rust range, such as `start..end` |
| Events | `objects()`, `objects_via(q)` | `links().objects()`, `links().with_qualifier(q).objects()` |
| Objects | `events()`, `events_via(q)` | `links().events()`, `links().with_qualifier(q).events()` |
| Objects | `targets()`, `targets_via(q)` | `relations(Direction::Outgoing).targets()`, with qualifier `q` |
| Objects | `sources()`, `sources_via(q)` | `relations(Direction::Incoming).sources()`, with qualifier `q` |

Two conditions on an object `o` are short as well. See [Traces](#traces).

| Condition | True if |
|---|---|
| `o.directly_follows(a, b)` | `o.trace().pairs()` contains a pair of the activities `a` and `b` |
| `o.eventually_follows(a, b)` | An event of `b` comes anywhere after one of `a` in the trace |

`with` and `without` take a path. To pass a count, use `filter`.

```compile_fail,E0308
use oceldb::{OCEL, Query};
fn invalid(ocel: &OCEL) {
    let _ = Query::new(ocel).objects().with(|o| o.events().exactly(1));
}
```

### Validation

`collect()` checks all names, types and steps before it reads a record, so an
error does not depend on the records in the log. It returns
`QueryError::Plan` with one of these reasons.

| `PlanError` | Cause |
|---|---|
| `UnknownActivity(name)`, `UnknownOType(name)` | The log does not declare the activity or object type |
| `UnknownField(name)` | No activity or no object type declares the field |
| `AmbiguousField(name)` | The field has several data types, and no selector chooses one |
| `FieldTypeMismatch { name, expected }` | The field exists, but never with the requested data type |
| `Invalid(reason)` | The parts of the query do not fit together. Examples are a name that is bound twice, a tested record that is read outside its filter, and more than 64 nested filters and bound records |

An unknown ID or qualifier is no error. It matches nothing.

## Reduce a log

A `Filter` is a list of rules that keep or remove records. `collect()` applies
them and returns a new, independent log.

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

// Orders that were paid, without technical events.
let paid = Filter::new(&ocel)
    .remove(|log| log.events().with_activity("print label"))
    .remove(|log| {
        let orders = log.objects().with_otype("order");
        orders.without(|order| order.events().with_activity("pay"))
    })
    .collect()?;

let events: Vec<_> = paid.events().map(|e| e.id()).collect();
assert_eq!(events, ["e1", "e2"]);
assert!(paid.object("o2").is_none());
# Ok::<(), Box<dyn std::error::Error>>(())
```

| Rule | Effect |
|---|---|
| `keep(\|log\| …)` | Keeps only the selected records among those of their kind |
| `remove(\|log\| …)` | Removes the selected records |
| `keep_activities(names)`, `remove_activities(names)` | Short for a rule with `log.events().with_activities(names)` |
| `keep_otypes(names)`, `remove_otypes(names)` | Short for a rule with `log.objects().with_otypes(names)` |

A rule selects records like a query, with the same steps, conditions and short
forms. `log.events()` and `log.objects()` start at what is left of the log.

| To select | Write |
|---|---|
| Events in a range of time | `log.events().during(start..end)` |
| Objects by their events | `log.objects().with(\|o\| o.events().with_activity("pay"))` |
| Events of selected objects | `log.objects().with_otype("order").events()` |
| Links | `log.events().links().with_qualifier("payer")` |
| Relations | `log.objects().relations(Direction::Outgoing)` |

- Rules apply in the order in which they are written. Each one sees only what
  the rules before it have left. A rule that counts the events of an order
  after one that keeps a range of time counts only those in the range.
- The links of removed events disappear with them, and so do the links and
  relations of removed objects.
- If a condition is unknown for a record, it is not selected. A keep rule drops
  the record and a remove rule leaves it.
- After the last rule, events without a link and objects without a link or
  relation are removed. This includes records that had none from the start.

The remaining records keep their IDs, values, order and complete histories.
All activities, object types and fields stay declared. `write(dir)` stores the
result at `dir` instead of a temporary directory.

A condition that does not fit the log returns `FilterError::Plan` with the
same [reasons](#validation) as a query. If the store cannot be written, the
result is `FilterError::Build`.

## Import and export files

The extension of a file selects its format, in upper or lower case. Each format
belongs to a Cargo feature. All of them are on by default.

| Format | Extensions | Feature | Import | Export |
|---|---|---|---|---|
| OCEL 2.0 JSON | `.json`, `.jsonocel` | `json` | Yes | Yes |
| OCEL 2.0 XML | `.xml`, `.xmlocel` | `xml` | Yes | Yes |
| OCEL 2.0 SQLite | `.sqlite`, `.sqlite3`, `.db` | `sqlite` | Yes | Yes |
| XES | `.xes` | `xml` | Yes | No |

To leave formats out, set `default-features = false` in `Cargo.toml` and list
the features you need. Building, opening, querying and filtering logs work
without any of them.

### Import

`OCEL::read(path)` imports a file with the default settings and discards
warnings. `OCEL::importer()` returns an `Importer` with these options.

| Method | Default | Effect |
|---|---|---|
| `memory_limit(bytes)` | 1 GiB | See [Memory and disk space](#memory-and-disk-space) |
| `epoch_is_initial(yes)` | `true` | Reads an object value at 1970-01-01T00:00:00Z as an [initial value](#data-types-and-time) |
| `skip_invalid(yes)` | `false` | [Skips invalid parts](#skip-invalid-parts) instead of rejecting the file |
| `case_type(name)` | `"case"` | The object type of the cases of an [XES log](#xes-logs) |

`import(path)` and `import_to(path, dir)` return the log and a `Report`.

```rust
# #[cfg(feature = "json")]
# {
use oceldb::OCEL;
use oceldb::io::import::Issue;

let dir = tempfile::tempdir()?;
let path = dir.path().join("orders.json");
std::fs::write(&path, r#"{
    "objectTypes": [], "eventTypes": [], "events": [],
    "objects": [{"id": "o1", "type": "order"}]
}"#)?;

let (ocel, report) = OCEL::importer().import(&path)?;
assert!(ocel.otype("order").is_some());
for warning in report.warnings() {
    println!("{}: {} times, such as {:?}", warning.issue, warning.count, warning.examples);
}
assert_eq!(report.count(Issue::UndeclaredType), 1);
# }
# Ok::<(), Box<dyn std::error::Error>>(())
```

An `Issue` is a rule that the input breaks. `issue.code()` returns the stable
code in the tables below, and `issue.rejects()` whether it stops the import by
default.
The importer rejects a file if it would have to guess which record, field or
time is meant. It then returns `ImportError::Rejected` and creates no store.
`error.issue()` returns the rule.

| Rejected | Cause |
|---|---|
| `syntax` | The file is not valid in its format, or a mandatory part is missing |
| `duplicate-id` | Two events or two objects have the same ID |
| `dangling-reference` | A link or relation names an event or object that does not exist |
| `undeclared-attribute` | A value belongs to an attribute that its type does not declare |
| `value-type` | A value cannot be read as the declared data type |
| `duplicate-event-value` | An event has two values for one attribute |
| `conflicting-declaration` | A type declares an attribute twice with different data types |
| `unknown-data-type` | An attribute has a data type that OCEL 2.0 does not define |
| `time` | A timestamp cannot be read or lies more than about 292,000 years from 1970 |
| `capacity` | The file has more records of one kind than a [log can hold](#limits-and-concurrency) |

Other irregularities lead to a warning. The report counts every occurrence and
describes the first three.

| Warning | What the importer does |
|---|---|
| `undeclared-type` | Declares the missing type without attributes. In SQLite, a missing type is a `syntax` error |
| `shared-id` | Keeps an event and an object with the same ID, which OCEL 2.0 forbids |
| `duplicate-relationship` | Keeps links or relations with the same ends and qualifier as separate records |
| `same-time-conflict` | Keeps different values of an object attribute at the same time. The last one in the file applies |
| `local-time` | Reads a timestamp without a time zone as UTC, in JSON and XML |
| `missing-time` | Reads a value of an object without a time as an [initial value](#data-types-and-time) |
| `sub-microsecond` | Cuts a timestamp off after the microseconds |
| `duplicate-declaration` | Merges repeated declarations that agree |
| `unknown-content` | Ignores content that the format does not define |
| `generated-id` | Creates an ID for an XES case without a name, or for an object whose ID is taken |
| `mixed-type` | Reads an XES attribute with several data types as float if all are numbers, else as text |
| `unsupported-content` | Ignores XES content that OCEL cannot represent |

The following is allowed and causes no warning.

- A number, boolean or time can be written as text. Booleans can be `true`,
  `false`, `1` or `0` in any case. An integer can be written as `3.0`.
- `null` and empty SQLite cells mean that there is no value.
- A relationship can lack a qualifier. This differs from an empty qualifier.
- An object attribute at the Unix epoch is an initial value.
  OCEL 2.0 writes initial values this way, so a real change at this instant
  cannot be told apart. Turn the rule off with `epoch_is_initial(false)`.
- A time can have the format of JavaScript's `Date.toString()`, such as
  `Mon Apr 03 2023 12:08:18 GMT+0200 (Central European Summer Time)`.
- XML files can use `<relationship>`, `<object>` or `<relobj>` for relationships.
- SQLite files can contain times without a zone, which count as UTC. The data
  type of an attribute follows from the declared type of its column.

Keep the file unchanged during the import. The lists of a JSON or XML file can
have any order. The import is fastest if both lists of types come before the
events and objects, because it reads the file twice otherwise.

#### Skip invalid parts

Some published logs break these rules. `skip_invalid(true)` leaves out what is
invalid and imports the rest. The report then also counts the issues from the
table of rejections, so you can see what is missing.

```rust
# #[cfg(feature = "json")]
# {
use oceldb::OCEL;
use oceldb::io::import::Issue;

let dir = tempfile::tempdir()?;
let path = dir.path().join("orders.json");
std::fs::write(&path, r#"{
    "objectTypes": [], "eventTypes": [{"name": "pay"}], "objects": [],
    "events": [{"id": "e1", "type": "pay", "time": "2024-01-09T15:00:00Z",
                "relationships": [{"objectId": "missing"}]}]
}"#)?;

let (ocel, report) = OCEL::importer().skip_invalid(true).import(&path)?;
assert_eq!(ocel.events().len(), 1);
assert_eq!(report.count(Issue::DanglingReference), 1);
# }
# Ok::<(), Box<dyn std::error::Error>>(())
```

| Issue | What is left out |
|---|---|
| `syntax` | The smallest part that lacks something or has a wrong shape, such as an attribute without a name or an event without a time |
| `duplicate-id` | Every event or object after the first valid one with the ID |
| `dangling-reference` | The link or relation |
| `undeclared-attribute`, `value-type` | The value |
| `duplicate-event-value` | Every value after the first valid one |
| `conflicting-declaration` | Every declaration after the first. Values that do not fit the first one are a `value-type` issue |
| `unknown-data-type` | The attribute. Its values are an `undeclared-attribute` issue |
| `time` | The event, or the value of an object |

An event or object is left out together with its values and relationships.
They are not counted again. Only in SQLite, where they have tables of their own,
the relationships of a missing record count as `dangling-reference`.

The importer still rejects a file that it cannot read as a whole, for example if
its JSON ends early or an SQLite file has no table `event`. It also rejects a
file with too many records. The IDs of all records stay in memory during the
import, beyond the memory limit.

### XES logs

XES logs record cases. The importer turns them into object-centric logs.

| XES | oceldb |
|---|---|
| Trace | An object of type `case`, or of the type set with `case_type`. Its ID is `concept:name` |
| Attribute of a trace | A field of the case with an initial value |
| Event | An event with the activity `concept:name` and the time `time:timestamp`. Its ID is the activity and a number, such as `approve_2` |
| `org:resource`, `org:role`, `org:group` | Objects of the types `resource`, `role` and `group` with IDs such as `resource:Ana` |
| Any other attribute of an event | A field of the activity |
| An attribute inside another one | A field named `outer/inner` |

Each event is linked to its case and to its resource, role and group. The
qualifier is the type of the object. If a second trace has the same name, its
ID gets a suffix, as in `7#2`. A trace without a name gets its number, as in
`case:5`. Both cause a `generated-id` warning.

Extensions, global attributes and classifiers are ignored without a warning.
Attributes of the log itself, lists, and attributes nested more than 16 levels
deep cause `unsupported-content`. An event without an activity or a time is a
`syntax` issue.

### Export

`ocel.export(path)` writes an OCEL 2.0 file. It replaces an existing file only
after the new one is complete. Importing the file gives an equal log, with
these exceptions.

- Initial values are written at the Unix epoch, as OCEL 2.0 prescribes. A value
  dated exactly at the epoch becomes an initial value when it is read again,
  unless you set `epoch_is_initial(false)`.
- XML 1.0 cannot represent most control characters. Exporting a log with such
  text to XML fails with `io::ErrorKind::InvalidData`.
- SQLite can lose the sign of a negative zero.

An unknown extension or a disabled format fails with
`io::ErrorKind::Unsupported`. The SQLite tables `event_object` and
`object_object` have no primary key, because a log can repeat a link and leave
its qualifier out.

## Errors

| Operation | Error | Variants |
|---|---|---|
| `build()`, `write(dir)` of a builder | `BuildError` | `DuplicateId`, `UnknownId`, `UnknownField`, `TypeMismatch`, `DuplicateValue`, `CapacityExceeded`, `Io` |
| `value`, `value_at`, `history` | `FieldError` | `Undeclared`, `WrongOwner`, `OtherLog` |
| `collect()` of a query | `QueryError` | `Plan(PlanError)`, `Arrow` |
| `collect()`, `write(dir)` of a filter | `FilterError` | `Plan(PlanError)`, `Build(BuildError)` |
| `read`, `import`, `import_to` | `io::import::ImportError` | `Rejected { issue, detail }`, `UnknownFormat`, `Io` |
| `open`, `export` | `std::io::Error` | |

All of them implement `std::error::Error`. `BuildError`, `PlanError`,
`QueryError`, `FilterError`, `ImportError` and `Issue` are non-exhaustive, so a
`match` needs a wildcard arm.

## Limits and concurrency

- A log can hold up to 2³² − 2 records of each kind, where each value of an
  object counts as a record. An event field reserves a place for every event of
  its activity, and all event fields of one data type share 2³² − 2 places. A
  larger input fails with `BuildError::CapacityExceeded`.
- Times range over the microseconds that fit into an `i64`, about 292,000 years
  before and after 1970.
- A log can be larger than the main memory. The operating system loads parts of
  the files when they are read.
- An `OCEL` is `Send` and `Sync`. Clones are cheap and share the store, so
  threads can read the same log at the same time.
- Until version 1.0, a new minor version can change the API and the storage
  format.
