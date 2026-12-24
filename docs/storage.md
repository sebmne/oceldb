# Storage format

This document specifies how oceldb stores a log on disk and gives the reasons
for each choice. It describes **format version 3**. It is written for people
who maintain the reader or the writer, or who need to know what a store
guarantees.

A store is a directory of flat files. Each file is an array of numbers or a
run of text, which oceldb maps into memory and reads in place. The sets and
functions in these files are those of
[Mathematical foundations](foundations.md).

- [Design](#design)
- [Conventions](#conventions)
- [Building blocks](#building-blocks)
- [Files of a store](#files-of-a-store)
- [Event values](#event-values)
- [Object histories](#object-histories)
- [Example](#example)
- [Size](#size)
- [Writing](#writing)
- [Validation](#validation)
- [Compatibility](#compatibility)

## Design

The format follows from four properties of the workload.

**Logs are written once and read many times.** An `OCEL` is immutable. The
writer can therefore sort all records and compute every index in advance, and
readers need no locks, no free space inside files and no log of changes.

**Queries follow links in both directions.** A query goes from events to
objects as often as from objects to events. The store keeps both directions of
every link and relation, so neither needs a search or a join. The reverse
direction costs 8 bytes per link and 4 bytes per object.

**Queries read few properties of many records.** Each property has a file of
its own. Reading the times of all events touches no IDs and no values.

**Logs can exceed the main memory.** All files are mapped. The operating
system loads the pages that are read and drops them again when memory is
short. Opening a store parses nothing and copies nothing.

Existing formats meet some of these needs.

| Alternative                    | Why it was not chosen                                                                                                                                              |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Apache Parquet                 | Pages are encoded and usually compressed. Reading one value means decoding a page, while following links reads single values at arbitrary positions                |
| Apache Arrow IPC files         | The columns can be mapped, but the format has no index for reverse navigation or for IDs. These would have to be stored as columns whose meaning only oceldb knows |
| SQLite, the format of OCEL 2.0 | Tables are stored row by row in B-trees. Every step along a link searches a tree                                                                                   |

oceldb reads and writes the OCEL 2.0 formats for exchange and returns query
results in Arrow memory.

The files are not compressed. Compression would reduce the size but rule out
reading in place.

## Conventions

**Positions.** The elements of a set with $n$ elements have the positions
$0, \dots, n-1$. A position identifies an element within one store and is not
stored itself. Positions are 32 bits wide.

**Numbers.** `u8`, `u32` and `u64` are unsigned integers, `i64` is a signed
integer in two's complement, and `f64` is an IEEE 754 double. All of them are
little-endian. Entries follow each other without padding, so entry $i$ of a
file with entries of $w$ bytes starts at byte $i \cdot w$. Files have no
header.

**Absence.** `NONE` is the `u32` value `0xFFFFFFFF`. It marks an absent
position. No element has this position.

**Times.** A time is an `i64` that counts microseconds since
1970-01-01T00:00:00Z.

**Data types.** A data type is a `u8`.

| Tag | Type      | Entry                       |
| --- | --------- | --------------------------- |
| 0   | `integer` | `i64`                       |
| 1   | `float`   | `f64`                       |
| 2   | `boolean` | `u8`, 0 or 1                |
| 3   | `string`  | A text, see [Texts](#texts) |
| 4   | `time`    | `i64`                       |

_Why 32-bit positions?_ Most of a store consists of positions. With 64 bits,
links and relations would take twice the space, and half as many would fit
into a cache line. The price is a limit of 2³² − 2 elements per set.

## Building blocks

### Texts

A sequence of $n$ texts named `x` consists of two files.

| File        | Entries       | Contents                                                          |
| ----------- | ------------- | ----------------------------------------------------------------- |
| `x.offsets` | $n + 1$ `u64` | Where each text starts in `x.bytes`, then the length of `x.bytes` |
| `x.bytes`   | Bytes         | All texts in UTF-8, one after the other                           |

Text $i$ consists of the bytes from `offsets[i]` up to but excluding
`offsets[i + 1]`. The first offset is 0, also if there are no texts.

### Bitmaps

A bitmap is a file of `u64` words. Bit $i$ is bit $i \bmod 64$ of word
$\lfloor i / 64 \rfloor$, counted from the least significant bit. Unused bits of
the last word are 0.

### Functions

A function $f\colon X \to Y$ between two sets is stored with its fibres. The
fibre of $y$ consists of all $x$ with $f(x) = y$.

| File        | Entries                     | Contents                                                                       |
| ----------- | --------------------------- | ------------------------------------------------------------------------------ |
| `f`         | $\lvert X \rvert$ `u32`     | $f(x)$ for each $x$                                                            |
| `f.offsets` | $\lvert Y \rvert + 1$ `u32` | Where each fibre starts in `f.members`, then $\lvert X \rvert$                 |
| `f.members` | $\lvert X \rvert$ `u32`     | The elements of the fibres, one fibre after the other, each in ascending order |

If $X$ is sorted by $f$, then the fibre of $y$ is the range of positions from
`offsets[y]` up to but excluding `offsets[y + 1]`. In this case `f.members`
would contain $0, 1, 2, \dots$ and is left out. The tables below call such a
function **sorted**.

_Why this layout?_ It is the compressed sparse row layout of graph libraries.
A fibre is found with two reads, its size is known without visiting it, and its
elements lie next to each other.

A file `f.g` contains another function $g$ on $X$ in the order of `f.members`.
Entry $i$ is $g(x)$ for the element $x$ in entry $i$ of `f.members`.

_Why store `f.g`?_ To go from an object to its events, a reader needs the event
of each link in the fibre. Without `object.event`, each of them would be a read
at an arbitrary position in `event`. The copy turns them into one sequential
read and costs 4 bytes per link or relation.

### Name indexes

A name index finds the position of a text among $n$ distinct texts. It is a
hash table with open addressing, stored as a file of `u32` slots.

- The number of slots $c$ is the smallest power of two that is at least $2n$,
  and at least 2.
- An empty slot contains `NONE`. Any other slot contains the position of a
  text.
- The hash is [rapidhash](https://github.com/Nicoshev/rapidhash) V3 of the
  UTF-8 bytes with the default seed. It has 64 bits.
- The home slot of a text is given by the top $\log_2 c$ bits of its hash.
- A text is stored in the first free slot from its home slot on. The search
  continues at slot 0 after the last slot. Texts are inserted in ascending
  order of their hash.

To look up a text, start at its home slot. Compare the text at the position in
each slot until it is equal or the slot is empty. At least half of the slots
are empty, so the search ends.

_Why the top bits?_ Texts that are sorted by hash are then sorted by home slot
as well. The writer can produce the table front to back from a sorted stream
and does not need to hold it in memory.

## Files of a store

The letters are the names of the sets in
[Mathematical foundations](foundations.md#2-logs).

```text
manifest
activities/      A    name.{offsets,bytes,index}
otypes/          T    name.{offsets,bytes,index}
qualifiers/      Q    name.{offsets,bytes,index}
events/          E    id.{offsets,bytes,index}  time  rank
                      activity  activity.offsets  activity.members
objects/         O    id.{offsets,bytes,index}
                      otype  otype.offsets
links/           L    event  event.offsets
                      object  object.offsets  object.members  object.event
                      qualifier
relations/       R    source  source.offsets
                      target  target.offsets  target.members  target.source
                      qualifier
event_fields/    F_E  name.{offsets,bytes}  type  owner  owner.offsets  start
event_values/    V    integer  float  boolean  string.{offsets,bytes}  time
                      {integer,float,boolean,string,time}.present
object_fields/   F_O  name.{offsets,bytes}  type  owner  owner.offsets
                      shift  words  base
object_values/   H    object  field  field.offsets  at
                      integer  float  boolean  string.{offsets,bytes}  time
                      {integer,float,boolean,string,time}.present
                      starts  occupied  before
```

Every file exists in every store, even if it is empty. `manifest` contains
`oceldb 3` followed by a line feed, nine bytes in total.

### Order of the elements

| Set                      | Sorted by                                                 | Ties                 |
| ------------------------ | --------------------------------------------------------- | -------------------- |
| Activities, object types | First mention in the input                                | None                 |
| Qualifiers               | First mention on a link, then first mention on a relation | None                 |
| Events                   | Time                                                      | Input order          |
| Objects                  | Object type                                               | Input order          |
| Links                    | Event                                                     | Input order          |
| Relations                | Source                                                    | Input order          |
| Event fields             | Activity                                                  | Order of declaration |
| Object fields            | Object type                                               | Order of declaration |
| Object values            | Field, object, time                                       | Input order          |

_Why sort?_ Each order turns a frequent question into a range of positions.
The events of a time window, the objects of a type, the links of an event and
the history of an object each lie next to each other and are found without
reading them.

### Columns

| File                                      | Entries                                 | Contents                                                  |
| ----------------------------------------- | --------------------------------------- | --------------------------------------------------------- |
| `events/time`                             | `i64`                                   | The time of each event                                    |
| `events/activity.*`                       | Function $E \to A$                      | The activity of each event                                |
| `events/rank`                             | `u32`                                   | The number of earlier events in the fibre of its activity |
| `objects/otype.*`                         | Sorted function $O \to T$               | The type of each object                                   |
| `links/event.*`                           | Sorted function $L \to E$               | The event of each link                                    |
| `links/object.*`                          | Function $L \to O$ with `object.event`  | The object of each link                                   |
| `links/qualifier`                         | `u32`                                   | A position in `qualifiers`, or `NONE`                     |
| `relations/source.*`                      | Sorted function $R \to O$               | The source of each relation                               |
| `relations/target.*`                      | Function $R \to O$ with `target.source` | The target of each relation                               |
| `relations/qualifier`                     | `u32`                                   | A position in `qualifiers`, or `NONE`                     |
| `event_fields/owner.*`                    | Sorted function $F_E \to A$             | The activity that declares each field                     |
| `object_fields/owner.*`                   | Sorted function $F_O \to T$             | The object type that declares each field                  |
| `event_fields/type`, `object_fields/type` | `u8`                                    | The data type of each field                               |

Fields have no name index. An activity or object type has few fields, so
comparing their names one by one is faster than a lookup in a table.

## Event values

`event_values` has one column per data type. A place in a column is called a
slot. A bitmap `<type>.present` says which slots have a value. The other slots
contain 0 or an empty text.

Each event field reserves one slot for every event of its activity, whether it
has a value or not. The slots of a field lie next to each other in the order of
the events. The value of event $e$ for field $f$ is in the column of the type
of $f$ at

```text
slot(e, f) = event_fields/start[f] + events/rank[e]
```

_Why reserve empty slots?_ A value is found with two reads and no search, and a
scan over one field reads one range. The layout assumes that most events have
values for the fields of their activity. An empty slot wastes 8 bytes and a bit,
or 1 byte and a bit for a boolean.

## Object histories

`object_values` contains one element for each value that was assigned to an
object. `object`, `field` and `at` say to what and from when. The time of an
initial value is the smallest `i64`, which sorts before all others. A value that is
dated at this instant cannot be told apart from an initial value. The Unix epoch
has no special meaning in a store. Only the
[import of OCEL 2.0 files](api.md#import-and-export-files) reads it as an initial
value by default.

The elements are sorted by field, object and time. The values of one field of
one object are therefore a range of positions, called a **history**. Reading a
value at time $t$ takes two steps: find the history, then find its last element
with `at` $\le t$.

### Find a value

The value of element $h$ with field $f$ is in the column of the type of $f$ at

```text
slot(h) = (h + object_fields/shift[f]) mod 2³²
```

_Why does one number per field suffice?_ The elements of a field lie next to
each other in $H$ and, in the same order, next to each other in their column.
The difference between the two positions is constant.

### Find a history

`object_values/starts` contains the position of the first element of each
history, in the order of $H$, and then $\lvert H \rvert$. A history ends where
the next one starts. The entries of field $f$ begin at
`object_fields/base[f]`, a `u64`.

Let $r$ be the position of the object among the objects of its type. There are
two layouts.

| Layout | `object_fields/words[f]`                  | Entries in `starts`                                                              | Entry of the object                   |
| ------ | ----------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------- |
| Dense  | `NONE`                                    | One for each object of the type. An empty history starts where the next one does | $r$                                   |
| Sparse | The first word of the field in `occupied` | One for each object that has a history                                           | The number of set bits before bit $r$ |

A sparse field has a bitmap of $\lceil n / 64 \rceil$ words in `occupied`,
where $n$ is the number of objects of the type. Bit $r$ says whether the object
has a history. For each of these words, `before` contains the number of set
bits of the field in the words before it. The entry of an object is then the
sum of one number in `before` and the set bits of a part of one word.

The writer chooses the dense layout if at least half of the objects of the type
have a history.

_Why two layouts?_ The dense layout finds a history without reading a bitmap.
With the rule above, it takes less than twice the space of the sparse one. For a
field that few objects use, the dense layout would mostly store empty histories.

_Why not store object values like event values?_ An object has any number of
values per field, so there is no fixed number of slots to reserve.

## Example

This program writes a small log and checks the contents of some files. It runs
as a test of the crate.

```rust
use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};

let t = Timestamp::from_unix_micros;
let parent = tempfile::tempdir()?;
let dir = parent.path().join("log");
OCEL::builder()
    .event_field("ship", "weight", DataType::Float)
    .object_field("order", "status", DataType::String)
    .event("e1", "place", t(10))
    .event("e2", "ship", t(20))
    .event("e3", "ship", t(30))
    .object("o1", "order")
    .object("i1", "item")
    .object("i2", "item")
    .link("e1", "o1", Some("creates"))
    .link("e2", "o1", None)
    .link("e2", "i1", Some("ships"))
    .link("e3", "i2", Some("ships"))
    .link("e3", "o1", None)
    .relation("o1", "i1", Some("contains"))
    .relation("o1", "i2", Some("contains"))
    .event_value("e2", "weight", Value::Float(2.5))
    .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
    .object_value("o1", "status", t(20), Value::String("shipped"))
    .write(&dir)?;

let bytes = |file: &str| std::fs::read(dir.join(file));
let column = |file: &str| -> std::io::Result<Vec<u32>> {
    let words = bytes(file)?;
    let words = words.chunks_exact(4);
    Ok(words.map(|word| u32::from_le_bytes(word.try_into().unwrap())).collect())
};
const NONE: u32 = u32::MAX;

// L → E is sorted, so its fibres need no members.
assert_eq!(column("links/event")?, [0, 1, 1, 2, 2]);
assert_eq!(column("links/event.offsets")?, [0, 1, 3, 5]);

// L → O with its fibres, and the event of each member.
assert_eq!(column("links/object")?, [0, 0, 1, 2, 0]);
assert_eq!(column("links/object.offsets")?, [0, 3, 4, 5]);
assert_eq!(column("links/object.members")?, [0, 1, 4, 2, 3]);
assert_eq!(column("links/object.event")?, [0, 1, 2, 1, 2]);

assert_eq!(bytes("qualifiers/name.bytes")?, b"createsshipscontains");
assert_eq!(column("links/qualifier")?, [0, NONE, 1, 1, NONE]);

// The activity `ship` was declared first, together with its field.
assert_eq!(bytes("activities/name.bytes")?, b"shipplace");
assert_eq!(column("events/activity")?, [1, 0, 0]);
assert_eq!(column("events/rank")?, [0, 0, 1]);

// Two slots for the weight of two shipments. Only the first has a value.
assert_eq!(bytes("event_values/float")?.len(), 2 * 8);
assert_eq!(bytes("event_values/float.present")?, 1u64.to_le_bytes());

// One history with two values.
assert_eq!(column("object_values/starts")?, [0, 2]);
assert_eq!(bytes("object_values/string.bytes")?, b"openshipped");
assert_eq!(bytes("manifest")?, b"oceldb 3\n");
# Ok::<(), Box<dyn std::error::Error>>(())
```

To find the events of `o1`, a reader does the following.

1. Look up `o1` in `objects/id.index`. The result is position 0.
2. Read entries 0 and 1 of `links/object.offsets`. The fibre covers places 0 up
   to but excluding 3.
3. Read places 0, 1 and 2 of `links/object.event`. The events are 0, 1 and 2,
   which are `e1`, `e2` and `e3`.

The file `links/object.offsets` has 16 bytes.

```text
00 00 00 00  03 00 00 00  04 00 00 00  05 00 00 00
```

To read the status of `o1` at time 15, the reader finds object type `order`
and its field `status` at position 0. `o1` is the first object of its type and
the layout is dense, so its history starts at `starts[0]` and ends before
`starts[1]`. The times in this range are $-2^{63}$ and 20. The last one that is
not later than 15 belongs to element 0. The shift of the field is 0, so the
value is text 0 of the string column, `open`.

## Size

The table lists the bytes of one element, without the bytes of its texts. The
index of $n$ IDs has between $2n$ and $4n$ slots, which gives the ranges.

| Element                | Bytes                     |
| ---------------------- | ------------------------- |
| Event                  | 40 to 48                  |
| Object                 | 32 to 40                  |
| Link, relation         | 20                        |
| Slot of an event value | 8⅛, or 1⅛ for a boolean   |
| Object value           | 24⅛, or 17⅛ for a boolean |
| Entry in `starts`      | 4                         |

For 100,000 events, 30,000 objects, 300,000 links and 30,000 relations with IDs
of 8 bytes and one or two fields per type, a store has 14.7 MB.

## Writing

The builder accepts records in any order and writes them in the order of the
store. It uses external merge sort, so the input can exceed the memory limit.

1. **Collect.** Records become rows of fixed width. Their texts go to a separate
   heap, and rows refer to them by offset, length and hash. When the buffers
   hold more than half of the memory limit, the largest one is written to a
   temporary file, sorted if it contains rows.
2. **Records.** Events are merged by time and objects by type. This assigns the
   positions. IDs are sorted by hash, which reveals duplicates and yields the
   name indexes.
3. **Links and relations.** Rows are joined with the sorted IDs, once for each
   end, and sorted by the first end. A second sort by the other end yields its
   fibres.
4. **Values.** Values are joined with the IDs, checked against the declared type,
   and sorted by slot or by field, object and time.
5. **Manifest.** The manifest is written last.

Every sort uses the input order for ties. The files therefore do not depend on
the memory limit.

A permanent store is written to a directory `.oceldb-write-*` beside its target
and renamed when it is complete. If writing fails, the directory is deleted and
nothing appears at the target. The target must not exist before. A store never
changes after the rename.

The writer forces all files to the disk with `fsync` before it renames the
directory, and the new name after it. After a power failure or a crash of the
operating system, the store is therefore either complete or missing. A missing
store can leave its directory `.oceldb-write-*` behind, which you can delete.
Some drives do not support `fsync`, for example network shares. A store on such a
drive can be incomplete after a crash. Temporary stores are never synced.

## Validation

`OCEL::open` checks the following in every build.

- The manifest contains exactly the version of the reader.
- The length of each file is a multiple of its entry size.
- The files of a set agree on its number of elements. For a function
  $f\colon X \to Y$, `f` and `f.members` have $\lvert X \rvert$ entries and
  `f.offsets` has $\lvert Y \rvert + 1$.
- All texts are valid UTF-8. Their offsets start with 0, are ascending, lie
  between characters and end with the length of the bytes.
- The number of slots of a name index is a power of two.
- Each presence bitmap has the right number of words for its column.
- The data types are known.

Only the check of the texts reads whole files. It makes reading a text free of
checks afterwards.

Builds with debug assertions also read all other files and check these
invariants.

1. Offsets of functions are ascending, start with 0 and end with
   $\lvert X \rvert$. Each fibre is ascending and contains exactly the elements
   that `f` takes to its $y$.
2. Each file `f.g` agrees with `g` and `f.members`.
3. Each name index contains every position once, and a lookup finds each text
   at its own position.
4. Events are sorted by time, and `rank` numbers the events of each activity.
5. Every qualifier is `NONE` or a position in `qualifiers`.
6. Field names are unique per activity or object type.
7. All slots of a field lie within its column.
8. Histories follow each other without gaps, belong to the object and field that
   leads to them, and are sorted by time. `before` counts the bits of
   `occupied`.

_Why not check everything always?_ Opening a large store would read all of it.
A store comes from the writer, which guarantees the invariants.

In a release build, other damage can lead to a wrong answer or a panic, but not
to undefined behavior. Numbers are valid whatever their bits are, and every
position is checked when it is used. The format has no checksums, so a wrong
number can go unnoticed.

Changing a file while it is mapped causes **undefined behavior**. No check can
prevent this.

## Compatibility

- **Versions.** A reader accepts exactly one format version. The version
  increases whenever a reader would misinterpret an existing file, which
  includes changes of the hash function or of the order of elements. There is no
  migration. Import the exchange file again, or export the log with the old
  version of oceldb and import it with the new one.
- **Byte order.** Stores are little-endian and require a little-endian machine,
  such as x86-64 or AArch64. oceldb maps the columns without converting them, so
  it does not support big-endian machines. It does not detect them either.
- **Location.** Files refer to each other only by their names within the store.
  A store that is not open can be moved or copied as a directory.
- **Changes.** Do not edit, add or replace files. To change a log, write a new
  store with a `Filter` or an `OCELBuilder`.

The reader and the writer are in
[`src/store/files`](../src/store/files/mod.rs). The tables that they fill are
in [`src/store/tables.rs`](../src/store/tables.rs).
