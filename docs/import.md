# Importing OCEL 2.0 and XES

Status: import (`src/io/import/`) and export (`src/io/export/`) are
implemented for JSON, XML and SQLite, with every rule below.
[XES](#xes) can be imported but not exported.

A store is trusted when it is opened (see [the model](ocel.md#implementation-status)).
Every check therefore happens once, when a log enters oceldb: in the
importer. This document fixes what the importer rejects, what it accepts
with a warning, and what it accepts silently, and how one set of rules
covers the three OCEL 2.0 exchange formats (JSON, XML, SQLite) without
duplicated code.

The formats are those of the
[OCEL 2.0 specification](https://arxiv.org/abs/2403.01975), sections 6–8.

## Principles

1. **Reject** when importing would mean guessing what the log says about
   identity or structure: which record an ID means, which field a value
   belongs to, when something happened. A rejected import writes nothing.
2. **Warn** when the importer changes or completes the input in a way the
   specification does not prescribe, or keeps something the specification
   forbids but our model allows. The log is imported; the report says
   what happened and how often.
3. **Accept silently** what the specification allows or prescribes, even
   when it needs translating (an epoch timestamp meaning "initial").
4. **Never drop data silently.** Anything not imported is either an error
   or a counted warning.
5. **One rule, one place.** Every rule has an issue code and is decided in
   shared code. Format readers only translate syntax.

The severities below are fixed for now. A per-code policy (for example,
dropping dangling references with a warning) may come later; the default
stays strict where a wrong answer to a query is possible.

## Issues and their default severity

### Reject

| Code | Issue | Why |
|---|---|---|
| `syntax` | The file is not valid JSON/XML/SQLite, or a mandatory part is missing (an event without `id`, `type` or `time`; a relationship without a target) | Nothing to interpret |
| `duplicate-id` | Two events, or two objects, with one ID | References become ambiguous |
| `dangling-reference` | A relationship names an event or object that does not exist (decided 2026-12-18: reject) | The link has no meaning; dropping it changes query answers |
| `undeclared-attribute` | A value for an attribute its type does not declare | No declared type, the path equation fails |
| `value-type` | A value that cannot be read as its attribute's declared type (`"abc"` for an integer) | The value would have to be invented |
| `duplicate-event-value` | One event with two values for one attribute | The model allows at most one |
| `conflicting-declaration` | One attribute declared twice on a type with different data types | The type of its values is unknown |
| `unknown-data-type` | An attribute type other than `string`, `integer`, `float`, `boolean`, `time` | The type of its values is unknown |
| `time` | A timestamp that cannot be parsed or is outside ±292,000 years | When it happened is unknown |
| `capacity` | More than 2³² − 1 records of one kind | Positions are 32 bits wide |

### Warn

| Code | Issue | What the importer does |
|---|---|---|
| `undeclared-type` | An event or object of a type with no declaration (JSON only; XML and SQLite need declarations) | Declares the type, without attributes |
| `shared-id` | An event and an object with the same ID (the specification requires disjoint IDs) | Keeps both: our model allows it |
| `duplicate-relationship` | The same (event, object, qualifier) or (source, target, qualifier) twice | Keeps both occurrences, as recorded |
| `same-time-conflict` | Two different values for one object attribute at the same time | Keeps both; the later one in the file wins, as in every read |
| `local-time` | A timestamp without time zone in JSON or XML | Reads it as UTC |
| `sub-microsecond` | A timestamp finer than a microsecond | Truncates to microseconds |
| `duplicate-declaration` | A type declared twice with compatible attributes | Merges the declarations |
| `generated-id` | XES: a case without a name, or an object whose ID is already taken | Makes up an ID |
| `mixed-type` | XES: an attribute with different types within one activity, or across cases | Reads integers and floats as floats, everything else as text |
| `unsupported-content` | XES: log attributes, lists, and attributes nested more than 16 deep | Ignores them |
| `unknown-content` | Keys, elements or columns the format does not define | Ignores them (in JSON: top-level keys; unknown keys inside an element are ignored without warning) |

Each warning is counted per code, with the first few occurrences as
examples. A report of a million identical warnings is one line.

### Accept silently

- An object attribute at the Unix epoch, `1970-01-01T00:00:00Z`, or without
  a time, is an **initial value** (`EffectiveTime::Initial`): this is how the
  specification encodes time 0. A real change at the epoch cannot be told
  apart; the option `epoch_is_initial = false` turns the translation off.
- Values written as JSON strings (`"500"` for an integer), as the
  specification's example does, are parsed by the declared type. Native
  JSON numbers and booleans are accepted too.
- Booleans `true`/`false` and `1`/`0`, in any case; integers written as
  floats without fraction (`3.0`).
- A `null` value, or an empty SQLite column, is no value: no row is added.
- A relationship without qualifier has an absent qualifier; an empty
  qualifier `""` stays empty. Both differ.
- Declared types and attributes that are never used.
- Repeated values in an object's history (`open`, `open`): the history
  keeps every assignment.
- In XML, relationships as `<relationship object-id qualifier>` (prose and
  example) and as `<object object-id qualifier>` (XSD).
- In SQLite, times without zone (`2022-01-09 15:00`, as in the
  specification's example): SQLite's own date functions read them as UTC.
- In SQLite, every non-empty cell of an `object_<type>` row is a value at
  the row's time (at the epoch, an initial value). Empty cells did not
  change and add nothing, so `ocel_changed_field` is not needed and no
  carry-forward happens: oceldb stores changes, not snapshots.
- In SQLite, an attribute's data type comes from its column's declared
  SQL type, by SQLite's affinity rules plus booleans and times: `BOOL` is
  boolean, `DATE` or `TIME` is time, then `INT` integer, `CHAR`, `CLOB`,
  `TEXT` string, `REAL`, `FLOA`, `DOUB` float, anything else string.

## Architecture

```text
   file.json ─▶ json reader ──┐
   file.xml  ─▶ xml reader  ──┼─▶ Rules ──────▶ OCELBuilder ─────▶ store
   file.db   ─▶ sqlite reader ┘   (local rules)  (global rules)
                                      │               │
                                      └──▶ Report ◀───┘
```

### Readers: syntax only

A reader turns its format into calls on one struct, `Rules`
(`src/io/import/rules.rs`), and does nothing else: no time parsing, no
type conversion, no rule.

```rust,ignore
rules.declare_type(Kind::Event, name)?;
rules.declare_attribute(Kind::Event, owner, name, data_type)?; // type as text
rules.event(id, activity, time)?;                              // time as text
rules.event_value(event, activity, name, Raw::Text("500"))?;
rules.object(id, otype)?;
rules.object_value(object, otype, name, Some(time), raw)?;      // None: initial
rules.link(event, object, qualifier)?;
rules.relation(source, target, qualifier)?;
rules.unknown("top-level key \"x\"")?;

enum Raw<'a> { Text(&'a str), Integer(i64), Float(f64), Boolean(bool), Null }
```

Every argument borrows from the reader's buffer, so streaming costs no
allocation per value. A value names its record's type, which every
format has at hand (JSON and XML nest values in their record, SQLite has
a table per type), so the rules need no map from IDs to types. Each reader
must deliver all type declarations before the first record, because
values are converted by their declared type. XML and SQLite have them
first by construction. In JSON the keys may come in any order; if
`events` or `objects` come before both type lists, the JSON reader skips
them and reads them in a second pass.

| Format | Reader | Streaming |
|---|---|---|
| JSON | `serde_json` over the mapped file, a visitor per top-level list | Element by element; two passes if types come late |
| XML | `quick-xml` pull parser | Element by element |
| XES | `quick-xml` pull parser | Element by element, always in two passes |
| SQLite | `rusqlite`, read-only | Row by row in `rowid` order; events in the order of the `event` table, each type's table joined alongside, so file order breaks ties of time |

SQLite also checks what its tables can get out of step on: an `event` row
without a row in its type's table, or a type table row for an ID that is
not a record of that type, is a syntax error.

### Importer: the local rules, once

`Rules` holds the declarations and the report, and for every call:

- parses timestamps with **one** parser for all formats (RFC 3339, the
  SQLite forms with a space and without zone, fractional seconds),
- applies the epoch rule,
- converts `Raw` values by the declared type,
- checks what one item alone can show (`undeclared-attribute`,
  `value-type`, `time`, …),
- records issues by code, rejecting or warning by their severity,
- hands the result to `OCELBuilder`.

All conversion and per-item rules live here; there is no other place that
knows what a valid timestamp or boolean is.

### Builder: the global rules

Some rules need the whole log: duplicate IDs, dangling references, two
values for one event field. They can only be checked where the log is
sorted and joined, which is the builder. It already finds them, and its
errors map to the same issue codes. It also finds the three global
warnings in passes it makes anyway: shared IDs by a merge join of the
event and object ID tables (both sorted by hash), repeated links and
relations within each first end's group (they are contiguous), and
conflicting object values as neighbours in H (sorted by field, object
and time). `OCELBuilder::build` ignores these findings; the importer
adds them to the report under the same codes.

So every rule is decided in exactly one of two places, the importer for
local rules and the builder for global ones, and both are the same for
every format.

### Public API

`let ocel = OCEL::read("orders.json")?;` uses the default import settings
and discards the warning report. Validation and I/O errors still reach
the caller. Use `OCEL::importer().import(path)` to keep the report, or
`import_to` to keep both the report and a persistent store.

```rust,ignore
use oceldb::OCEL;

let (ocel, report) = OCEL::importer()
    .memory_limit(256 << 20)
    .import_to("orders.json", "orders.oceldb")?;

for warning in report.warnings() {
    eprintln!("{} occurred {} times", warning.issue, warning.count);
}
```

Reopen the completed store with `OCEL::open("orders.oceldb")?`. The
`json`, `xml` and `sqlite` Cargo features control which exchange formats
are available. Native stores can be opened without these features.

### Tests: the same rules, proven

- **Format equivalence:** one log, exported to all three formats, must
  import to byte-identical stores (`tests/export.rs`, and Enron by hand:
  JSON, XML and SQLite give the same store).
- **One test per issue code,** run against every format that can express
  the issue, checking severity and count.
- **Large input:** a generated JSON file larger than the memory limit,
  imported with a 1 MiB limit, gives the same store as with the default.

## Export

`ocel.export(path)` selects the format by extension and writes a temporary
file before renaming it to the destination. It lists
every record in the log's own orders: types in declaration order, objects
by type, events by time, links and relations as stored. So an export
imports back to an equal log, and exporting that again gives the same
text; the tests check both. Initial object values are written at the
epoch, as the specification does, so a value dated exactly at the epoch
comes back as an initial value unless `epoch_is_initial(false)` is set.

In XML every value is text, floats in the shortest form that parses back
exactly; relationships are written as `<relationship>`. XML 1.0 cannot
hold control characters other than tab, line feed and carriage return
(nor U+FFFE, U+FFFF), not even as character references, so exporting a
log with such a string to XML fails; JSON holds them. Carriage returns,
and tabs and line feeds in XML attributes, are written as character
references so that parsers keep them.

SQLite gets the specification's tables, with columns declared `TEXT`,
`INTEGER`, `REAL`, `BOOLEAN` or `TIMESTAMP`. An object's first initial
value of each field shares one row at the epoch; every other value is a
row of its own that names its column in `ocel_changed_field`. The tables
`event_object` and `object_object` have no primary key, because a log may
repeat a link and may leave qualifiers absent, which the specification's
keys forbid. NaN is written as the text `NaN` (SQLite would store
`NULL`); SQLite turns -0.0 into 0.0, so that float loses its sign.

In JSON, values are native where JSON has the type (integers, floats,
booleans); times, and floats JSON cannot write (NaN, infinities), are
strings that the importer reads back exactly. Times are RFC 3339 in UTC,
with microseconds only when there are any, and ISO 8601 expanded years
(`+10000-…`) beyond 9999.

## XES

[XES](https://www.xes-standard.org/) (IEEE 1849) records cases: a trace is
one case with its events. The reader (`src/io/import/xes.rs`) turns such a
log into an object-centric one and hands it to the same `Rules`.

| XES | OCEL |
|---|---|
| Trace | Object of type `case`, or of the type set with `case_type`. Its ID is its `concept:name` |
| Trace attribute | Attribute of the case, as an initial value. This includes `concept:name` |
| Event | Event whose ID is its activity and a number, such as `approve_1` and `approve_2`. Each activity counts its events in the order of the file |
| `concept:name` of an event | Activity |
| `time:timestamp` of an event | Time |
| `org:resource`, `org:role`, `org:group` of an event | Objects of type `resource`, `role` and `group`, with the ID `resource:Ana` and the name in `concept:name` |
| Any other event attribute, such as `lifecycle:transition` | Attribute of the activity |
| Attribute inside another one | Attribute `outer/inner` |

Every event is linked to its case and to the other objects, with the type of
the object as the qualifier. An event outside a trace has
no case. An empty resource, role or group names nobody and is left out.

The prefix in `resource:Ana` is there because all objects of a log share one
space of IDs, and a case and a resource are often both called `1`.

**IDs.** XES requires neither unique nor any case names. Two traces with one
name stay two cases: the second gets the ID `name#2`. A trace without a name
gets `case:5` if it is the fifth one. Both are a `generated-id` warning. The
event IDs depend only on the file, so importing it again gives the same.

**Types.** XES declares no attributes, every value brings its own type. A
first pass over the file therefore collects the attributes and their types, and
the second one reads the records. `string`, `id`, `date`, `int`, `float` and
`boolean` become the types of OCEL.

**Rejected.** An event without `concept:name` or `time:timestamp` is a
`syntax` error, because an OCEL event needs both. Two of either, or of the
same organizational attribute, in one event are a `duplicate-event-value`.

**Order.** oceldb orders events by time. Events of a case with equal times
keep the order of the file. If the timestamps of a trace contradict its order,
the timestamps win.

**Left out.** Extensions, global attributes and classifiers describe the
attributes of a log and hold no data of it, so they are ignored without a
warning. OCEL has no place for attributes of the log itself or for lists.

**Name of the case type.** `OCEL::importer().case_type("loan")` imports
every case as a `loan`. The qualifier and the IDs of cases without a name
(`loan:5`) follow it. If the log also has objects of that type, such as
`resource`, both share the type and a `duplicate-declaration` warning says so.

## Open questions

- Should the epoch rule apply to the epoch only, or to every time before
  the first event of the log?
- Export (oceldb to OCEL 2.0) is built alongside (decided 2026-12-18),
  so the format-equivalence tests generate their own files.
