# oceldb for Python

Read, build, query, filter and export object-centric event logs (OCEL 2.0). The log is
stored as memory-mapped columns, so it can be larger than RAM.

```bash
pip install oceldb
```

These are bindings of the Rust crate [oceldb](https://crates.io/crates/oceldb)
with the same names.

> **Version 0.11 is a rewrite.** It shares no API with 0.10, which was built
> on Polars. Pin `oceldb<0.11` to stay on the old one.

```python
from oceldb import OCEL

ocel = OCEL.read("orders.json")       # JSON, XML, SQLite or XES
print(ocel)                           # its activities and object types
print(ocel.events())                  # a table of events

order = ocel.object("o1")             # None if there is no such object
for link in order.links():
    event = link.event()
    print(event.time(), event.activity().name())

order.history("status")               # [(None, 'open'), (datetime(...), 'paid')]
ocel.export("orders.sqlite")
```

Import options and a report of warnings come with an importer:

```python
loans, report = OCEL.importer().case_type("loan").import_("loans.xes")
for warning in report.warnings():
    print(warning.issue, warning.count, warning.examples)
```

An invalid file is rejected. `skip_invalid(True)` leaves out only the invalid
parts, such as links to missing objects, and counts them in the report:

```python
ocel, report = OCEL.importer().skip_invalid(True).import_("p2p.json")
report.count("dangling-reference")
```

## Queries

A query starts at all events or all objects and takes steps along their links
and relations. `collect()` runs it.

```python
from oceldb import Query

orders = Query(ocel).objects().with_otype("order")

# Orders that were paid more than once.
twice = orders.filter(lambda o: o.events().with_activity("pay").at_least(2))
twice.collect()                        # a polars.DataFrame
```

`filter` takes a function that receives the tested record and returns a
condition. It runs once, when the query is written, and the query itself runs
without Python. Compare with `==`, `!=`, `<`, `<=`, `>`, `>=` and `is_in(...)`.
Combine conditions with `&`, `|` and `~`, with parentheses around each
comparison. `and`, `or`, `not` and `in` raise an error.

```python
# Shipments after which one of their orders was still paid.
shipments = Query(ocel).events().with_activity("ship")
early = shipments.with_(
    lambda s: s.objects_via("order").events().with_activity("pay").after(s.time())
)

large = Query(ocel).events().filter(
    lambda e: (e.activity() == "pay") & (e.value("amount") > 100)
)
```

`bind` keeps the records of an earlier step in the result. A name from
`oceldb.expr.binding` lets later filters read them.

```python
from oceldb.expr import binding

payment = binding.event("payment")
rows = (
    Query(ocel)
    .events()
    .with_activity("pay")
    .bind(payment.include("amount"))   # payment.id, …, payment.amount
    .objects()
    .bind("order")                     # order.id, order.otype
    .events()
    .after(payment.time())
    .collect()                         # id, activity, time
)
```

Only a single record has properties, such as the tested one, the `object()` of a
tested link or the last event of a tested object. `o.events()` leads to several
events, so `o.events().activity()` is an error, which mypy and other type checkers
find as well. Use `o.events().with_activity(...)` or another filter there.

`traces()` stands for the events of each object in the order of the log. A single
object, such as the tested `o` of a condition, has a `trace()` instead. `first()`,
`last()` and `nth(n)` select one event of each trace, and `pairs()` all events
that follow each other directly. `filter()` on a trace first removes events, so
these steps only see the others. `before(time)`, `after(time)` and
`during(start, end)` do the same with a time.

```python
from datetime import timedelta

# Orders that were paid directly after the confirmation, or at any time after it.
orders.filter(lambda o: o.directly_follows("confirm", "pay"))
orders.filter(lambda o: o.eventually_follows("confirm", "pay"))

# Orders that end with a payment. Without any event, this is neither true nor false.
orders.filter(lambda o: o.trace().last().activity() == "pay")

# Steps of an order that took more than two days.
slow = orders.traces().pairs().filter(
    lambda p: p.target().time() > p.source().time() + timedelta(days=2)
)
slow.collect()                         # object.id, …, source.id, …, target.id, …
slow.objects()                         # the orders, for further steps

# From each arrival to the start that comes next, whatever happens in between.
waits = orders.traces().filter(
    lambda e: e.activity().is_in(["arrive", "start"])
).pairs().filter(
    lambda p: (p.source().activity() == "arrive") & (p.target().activity() == "start")
)

# Payments of orders whose last event before was a check.
Query(ocel).events().with_activity("pay").with_(
    lambda e: e.objects().traces().before(e.time()).last().with_activity("check")
)

# How often one activity directly follows another, for each object type.
ocel.directly_follows_graph()          # otype, source, target, count

[event.id() for event in ocel.object("o1").trace()]
```

The result is a `DataFrame` of [polars](https://pola.rs), which is installed with
oceldb. Other libraries can read it, such as pandas with
`pandas.DataFrame.from_arrow(rows)`, pyarrow with `pyarrow.table(rows)`, or DuckDB.

The [API document](https://github.com/sebmne/oceldb/blob/master/docs/api.md#query-a-log)
describes all steps, conditions and columns. It is written for Rust, and the
table below lists what differs.

## Filters

A filter keeps or removes records and returns a new log. Each rule sees only
what the rules before it have left. Events without a link, and objects
without a link or a relation, are removed at the end.

```python
from oceldb import Filter

paid = (
    Filter(ocel)
    .remove_activities(["print label"])
    .keep(lambda log: log.objects().with_(lambda o: o.events().with_activity("pay")))
    .collect()                         # or .write("paid.oceldb")
)
```

## Build a log

```python
from datetime import datetime, timezone

time = datetime(2024, 1, 1, tzinfo=timezone.utc)
built = (
    OCEL.builder()
    .event_field("pay", "amount", "float")
    .object_field("order", "status", "string")
    .event("e1", "pay", time)
    .object("o1", "order")
    .link("e1", "o1", "for")
    .event_value("e1", "amount", 120.0)
    .object_value("o1", "status", None, "open")     # from the start
    .object_value("o1", "status", time, "paid")
    .build()                           # or .write("log.oceldb"), for OCEL.open
)
```

Records can be added in any order, also in a loop with one call per line.
`build` and `write` check the input and raise a `BuildError`.

## Differences from Rust

| Rust | Python |
| --- | --- |
| `Importer::import` | `import_`, as `import` is a keyword |
| `Option` | The value or `None` |
| `Timestamp` | `datetime` in UTC. A `datetime` without a time zone is rejected |
| `EffectiveTime::Initial` | `None` |
| `Duration` | `timedelta` |
| `DataType`, `Issue` | Their names as `str`, such as `"float"` |
| `Values` | A `dict` from field name to value |
| `Links`, `Trace`, `Relations`, `Fields`, `History` | A `list` |
| `Steps<O, EventVar>` | `SingleEvent` for a single record, `EventSteps` for several, and so on |
| `eq`, `ne`, `lt`, `le`, `gt`, `ge` in conditions | `==`, `!=`, `<`, `<=`, `>`, `>=` |
| `and`, `or`, `!` in conditions | `&`, `\|`, `~` |
| `with` | `with_`, as `with` is a keyword |
| `during(start..end)` | `during(start, end)`, without the end |
| `reachable(usize::MAX, …)` | `reachable(None, …)` |
| `oceldb::expr::{binding, field}` | `oceldb.expr.binding`, `oceldb.expr.field` |
| `link(e, o, None)`, `relation(s, t, None)` | `link(e, o)`, `relation(s, t)` |
| `OCELBuilder` is moved by each call | Each call changes the builder and returns it. `build` and `write` use it up |
| `RecordBatch` of the `arrow` crates | `polars.DataFrame` |
| `PlanError`, `BuildError` as `Result` | Exceptions of the same name, which are also `ValueError` |
| Failed file access | `OSError` |
| `FieldError` | `KeyError` |
| `ImportError::Rejected` | `RejectedError` with `issue` and `detail` |

The Rust compiler rejects a comparison of different types, such as a time with
a number. Python raises a `TypeError` when the query is written, or a
`PlanError` when it runs. Only an integer can stand for a float, as in
`e.value("amount") > 100`.

## Development

```bash
uv sync
uv run maturin develop
uv run pytest
```
