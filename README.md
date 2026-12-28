# oceldb

**Read, build, and traverse object-centric event logs (OCEL 2.0) in Rust.**

A single shipment can involve an order, several items, and a package.
oceldb keeps the shipment as one event. Follow its links to the objects
involved, traverse relations between them, and read each object's attributes
as they were when the shipment left.

Logs are immutable. Memory-mapped columns and on-disk sorting let you work
with logs larger than RAM.

[Quick start](#quick-start) · [Worked example](#was-the-order-paid-when-the-item-shipped) · [Large logs](#large-logs-and-persistent-stores) · [API guide](docs/api.md) · [Foundations](docs/foundations.md)

## Quick start

```sh
cargo add oceldb
```

The [Python package](https://pypi.org/project/oceldb/) has the same classes
and methods, see its [README](python/README.md). The examples below use the
Rust API. A new minor version can change the API and the store format.

### Read and export a log

With an OCEL 2.0 file named `orders.json` in the working directory, this
program counts events by activity and exports the log to `orders.xml`.

```rust,no_run
use oceldb::OCEL;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ocel = OCEL::read("orders.json")?;

    for activity in ocel.activities() {
        println!("{}: {}", activity.name(), activity.events().len());
    }

    ocel.export("orders.xml")?;
    Ok(())
}
```

`OCEL::read` propagates import errors and discards warnings. To inspect
warnings, use `let (ocel, report) = OCEL::importer().import("orders.json")?;`.

An invalid file is rejected. `OCEL::importer().skip_invalid(true)` leaves out
only the invalid parts, such as links to missing objects, and counts them in
the report.

## Was the order paid when the item shipped?

This example runs without an input file. The shipment links to an item.
To find the order, follow the incoming `contains` relation from the item
back to its source.

```text
ship (e1) ── shipped item ──▶ item (i1) ◀── contains ── order (o1)
```

```rust
use oceldb::{DataType, Direction, EffectiveTime, OCEL, Timestamp, Value};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let shipped_at = Timestamp::from_unix_micros(20);
    let paid_at = Timestamp::from_unix_micros(30);
    let pending = Value::String("pending");
    let paid = Value::String("paid");

    let ocel = OCEL::builder()
        .object_field("order", "status", DataType::String)
        .object("o1", "order")
        .object("i1", "item")
        .relation("o1", "i1", Some("contains"))
        .object_value("o1", "status", EffectiveTime::Initial, pending)
        .object_value("o1", "status", paid_at, paid)
        .event("e1", "ship", shipped_at)
        .link("e1", "i1", Some("shipped item"))
        .build()?;

    let shipment = ocel.event("e1").expect("shipment added above");
    let item = shipment.links().next().expect("one shipped item").object();
    let order = item
        .relations(Direction::Incoming)
        .find(|r| r.qualifier() == Some("contains"))
        .expect("item belongs to an order")
        .source();

    assert_eq!(order.id(), "o1");
    assert_eq!(order.value_at("status", shipment.time())?, Some(pending));
    assert_eq!(order.value_at("status", paid_at)?, Some(paid));
    Ok(())
}
```

The order was still **pending** at shipment. `value_at` includes changes
at the requested instant, so the status is **paid** at `paid_at`. If several
assignments share a timestamp, the last one added wins. The full history
is available through `order.history("status")?`.

## Large logs and persistent stores

`OCEL::read`, `OCEL::builder().build()` and `Filter::collect()` create temporary
stores that last until the final `OCEL` handle is dropped. For repeated
analysis, use `import_to` with a new directory whose parent already exists.

```rust,no_run
use oceldb::OCEL;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (ocel, report) = OCEL::importer()
        .memory_limit(512 << 20) // 512 MiB for sorting buffers
        .import_to("orders.json", "orders.oceldb")?;

    for warning in report.warnings() {
        eprintln!("{} occurred {} times", warning.issue, warning.count);
    }
    println!("Imported {} events", ocel.events().len());
    Ok(())
}
```

- **Reopen** with `let ocel = OCEL::open("orders.oceldb")?;` to skip parsing
  and sorting. When building from records, finish with `.write("orders.oceldb")?`
  to create the same kind of store.
- **Plan for disk space.** The builder can spill sorted rows to temporary
  files. `memory_limit` controls buffering. Catalogues, parsers, and mapped
  pages can use additional memory.

> [!WARNING]
> Only open trusted, unmodified stores produced by a compatible version of
> oceldb. A damaged store can give wrong answers or cause a panic. Keep the files
> unchanged while the log or any clone is open, because changing mapped files
> can cause undefined behavior.

## Exchange formats

The file extension selects the reader or writer. All three Cargo features
are enabled by default. Keep the input file unchanged during import.

| Format | Feature | Extensions |
| --- | --- | --- |
| JSON | `json` | `.json`, `.jsonocel` |
| XML | `xml` | `.xml`, `.xmlocel` |
| XES, import only | `xml` | `.xes` |
| SQLite | `sqlite` | `.sqlite`, `.sqlite3`, `.db` |

Use `default-features = false` to work with native stores and the builder
alone. Add `features = ["json"]` to enable just JSON exchange.

An XES log becomes object-centric on import. Cases, resources, roles and
groups turn into objects that the events link to. Name the type of the cases
with `OCEL::importer().case_type("loan")`. The default is `case`.

The lists of a JSON or XML file can have any order. The import is fastest if both
lists of types come before the records, because it reads the file twice otherwise.
See the [import and export rules](docs/api.md#import-and-export-files) for validation rules,
warnings, and how initial values are encoded.

## API rules

| Task | API | Behavior |
| --- | --- | --- |
| Look up a record | `ocel.event(id)`, `ocel.object(id)` | Unknown IDs return `None`. |
| Find a declaration | `event.activity()`, `object.otype()` | The declaration exposes its fields and instances. |
| Iterate over events | `ocel.events()`, `activity.events()` | Events follow time order. Ties preserve insertion order. |
| Follow event links | `event.links()`, `object.links()` | Each occurrence keeps its qualifier. Repeated links count separately. |
| Follow the events of an object | `object.trace()` | Each event occurs once, in the order of the log. |
| Traverse object relations | `object.relations(direction)` | Incoming and outgoing traversals preserve the original source and target. |
| [Query linked objects](docs/api.md#shortcuts) | `Query::new(&ocel).events().with_activity("ship").objects_via("item")` | Follow links qualified as `item` from shipments to distinct objects. |
| [Repeat an object path](docs/api.md#repeated-steps) | `orders.reachable(3, \|o\| o.targets_via("contains"))` | Visit distinct objects through one to three containment relations. |
| [Filter by cardinality](docs/api.md#paths-in-conditions) | `orders.filter(\|o\| o.events().with_activity("pay").exactly(1))` | Keep orders with one distinct payment event. |
| [Find what follows directly](docs/api.md#traces) | `orders.filter(\|o\| o.directly_follows("confirm", "pay"))` | Keep orders with a payment directly after a confirmation. |
| [Read an event of a trace](docs/api.md#traces) | `orders.filter(\|o\| o.trace().last().activity().eq("pay"))` | Keep orders that end with a payment. Without any event, the answer is unknown. |
| [Count what follows directly](docs/api.md#traces) | `ocel.directly_follows_graph()` | Return one Arrow batch with the count for each object type and two activities. |
| [Keep an earlier record](docs/api.md#keep-earlier-records) | `orders.bind("order").events()` | Return each order with each of its events. Use `binding::object("order")` to read the order in later filters. |
| [Include attributes in Arrow](docs/api.md#keep-earlier-records) | `.bind(payment.include("amount"))`, `.bind(order.include_at("status", payment.time()))` | Append `payment.amount` and the order's status at payment time as `order.status`. |
| Read [query results](docs/api.md#results) | `orders.collect()?` | Return one Arrow batch. The rows have no particular order. |
| [Reduce a log](docs/api.md#reduce-a-log) | `Filter::new(&ocel).keep(\|log\| log.events().with_activity("ship")).collect()?` | Create an independent OCEL with the shipments and the objects connected to them or to each other. |
| [Filter by attributes](docs/api.md#fields-in-conditions) | `e.value("amount").gt(100.0)`, `o.value_at("status", e.time()).eq("open")` | Use a typed selector such as `field::float("amount")` for names with multiple types. |
| Read an attribute | `event.value(name)`, `object.value_at(name, time)` | An unset field returns `Ok(None)`. An undeclared field returns `Err(FieldError::Undeclared(_))`. |

Record handles borrow the log. You can read an `OCEL` from multiple threads.
Clones share storage and record identities. Opening the same directory
twice gives each log its own record identities.

## Development

From the repository root, run the tests and build the Rust API reference.

```sh
cargo test --locked --all-features
cargo doc --locked --all-features --no-deps --open
```

- [Rust API](docs/api.md) describes how to create, read, query, reduce and exchange logs.
- [Storage format](docs/storage.md) specifies the files of a store and the reasons for their layout.
- [Mathematical foundations](docs/foundations.md) defines logs, queries and filters.

## License

[MIT](LICENSE)
