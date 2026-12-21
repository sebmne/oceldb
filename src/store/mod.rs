//! Memory-mapped storage for one immutable [`Snapshot`].
//!
//! [`build`] writes a directory of flat columns. [`read`] implements the
//! typed operations used by the public handles. Temporary and persistent
//! logs share this layout. A temporary snapshot additionally owns the
//! directory that holds its files.
//!
//! # Format
//!
//! Each set has a position space. A function stores one target position
//! per source position. Its reverse [fibres](fibre) use offsets and an
//! optional permutation of the sources. The two endpoint functions of
//! each edge retain the same occurrence key in both traversal directions.
//!
//! The directory layout below uses the notation in `docs/ocel.md`.
//!
//! ```text
//! log/
//!   manifest                  format version
//!   activities/               set A
//!     name.offsets name.bytes   name: A → S
//!     name.index                name⁻¹, a hash table
//!     events.offsets            fibres of activity: E → A
//!     events.members            (only if E is not sorted by activity)
//!     fields.offsets            fibres of owner: F_E → A (F_E sorted by it)
//!   otypes/                   set T
//!     name.* name.index         name: T → S and its inverse
//!     objects.offsets           fibres of otype: O → T (O is sorted by it)
//!     fields.offsets            fibres of owner: F_O → T
//!   events/                   set E, sorted by time, then input order
//!     id.offsets id.bytes       eid: E → S
//!     id.index                  eid⁻¹
//!     time                      time: E → I       [i64]
//!     rank                      place among the events of its activity [u32]
//!     activity                  activity: E → A   [u32]
//!     links.offsets             fibres of event: L → E (L is sorted by it)
//!   objects/                  set O, sorted by type, then input order
//!     id.* id.index             oid: O → S and its inverse
//!     otype                     otype: O → T      [u32]
//!     links.offsets .members    fibres of object: L → O
//!     links.event               event ∘ links.members [u32]: the events of
//!                               each object, one per link, without the
//!                               detour through L (4 bytes per link)
//!     out.offsets               fibres of source: R → O (R is sorted by it)
//!     in.offsets .members       fibres of target: R → O
//!     in.source                 source ∘ in.members [u32], as links.event
//!   links/                    set L, sorted by event, then input order
//!     event                     event: L → E      [u32]
//!     object                    object: L → O     [u32]
//!     qualifier                 q: L → Q ⊔ {⊥}    [u32], ⊥ = u32::MAX
//!   relations/                set R, sorted by source, then input order
//!     source                    source: R → O     [u32]
//!     target                    target: R → O     [u32]
//!     qualifier                 q: R → Q ⊔ {⊥}    [u32]
//!   qualifiers/               the qualifiers used by L and R, Q
//!     name.* name.index
//!   event_fields/             set F_E, sorted by owner, then declaration
//!     name.*                    name: F_E → S (unique per owner)
//!     owner                     owner_E: F_E → A  [u32]
//!     type                      type_E: F_E → DataType [u8]
//!     start                     first slot of the field's block [u32]
//!   object_fields/            set F_O, like event_fields/, and
//!     words                     first word of the field in object_values/occupied,
//!                               or ⊥ if the field is dense [u32]
//!     base                      first pair of the field in object_values/bounds [u64]
//!     shift                     slot − h in the type column, wrapping [u32]
//!   object_values/            set H, by field, object, initial first, time
//!     <type columns>            as in event_values/, slot = h + shift
//!     occupied                  per sparse field, a bit per object of its
//!                               type (by rank): has values [u64 bitmap]
//!     before                    set bits before each word, per field [u32]
//!     bounds                    pairs: initial and dated ranges, one per
//!                               object (dense field) or per set bit (sparse)
//!     at                        at: H → I [i64] (0 for initial values)
//!   event_values/             set V, as blocks of slots (see attrs.rs)
//!     integer float boolean time string.*   one column per data type
//!     <type>.present            which slots are set [u64 bitmap]
//! ```
//!
//! The fibres of a function f: X → Y are stored with Y, named after X
//! (`out` and `in` for R, which has two arrows into O).
//!
//! | File        | Role                                              |
//! |-------------|---------------------------------------------------|
//! | `disk.rs`   | typed mappings and all `unsafe` operations       |
//! | `column.rs` | `Column<T>` and `Strings`: data functions          |
//! | `index.rs`  | `NameIndex`: an injective name read backwards     |
//! | `fibre.rs`  | `Fibres`: a function read backwards                |
//! | `attrs.rs`  | fields and value columns                          |
//! | `key.rs`    | sorts as types: `Key<X>`, `Rank<X>`, `Keys`       |
//! | `read.rs`   | the typed arrows the API follows                  |
//! | `build/`    | `OCELBuilder`: the only code that writes a store  |
//!
//! # Addressing values
//!
//! - Values are grouped by field, so every field is one contiguous,
//!   single-typed block, read only by queries on that field. Object
//!   values (H) are sorted by (object type, field, object, time).
//! - An attribute (record, field) is not stored as a pair. An event
//!   value's slot is computed: block start + rank of the event within its
//!   activity. An object's history is found through `bounds`, by rank.

mod attrs;
mod build;
mod column;
mod disk;
mod fibre;
mod index;
mod key;
mod read;

use std::fs;
use std::io;
use std::path::Path;

pub(crate) use attrs::{Fields, Values};
pub(crate) use build::Findings;
pub use build::{BuildError, OCELBuilder};
use column::{Column, Strings, invalid};
#[cfg(any(feature = "json", feature = "xml"))]
pub(crate) use disk::Mapped;
use fibre::Fibres;
use index::NameIndex;
pub(crate) use key::{A, E, FE, FO, Key, Keys, L, O, Q, R, Rank, T};
pub(crate) use read::{Entries, Owner, Walk};
use tempfile::TempDir;

/// Identifies the complete native format, including index probe rules.
///
/// Change the version when a reader would interpret any existing column
/// differently, even if widths and filenames stay the same.
const MANIFEST: &str = "oceldb 2\n";

/// Enables cross-column checks and UTF-8 validation with debug assertions.
///
/// All builds check the manifest and structural constraints such as file
/// alignment, matching column lengths and field type tags. Other invariants
/// depend on the writer and on file immutability. See [`disk`].
pub(crate) const VERIFY: bool = cfg!(debug_assertions);

/// One immutable log. Shared by every clone of [`OCEL`](crate::OCEL).
pub(crate) struct Snapshot {
    pub(crate) activities: Activities,
    pub(crate) otypes: OTypes,
    pub(crate) events: Events,
    pub(crate) objects: Objects,
    pub(crate) links: Links,
    pub(crate) relations: Relations,
    pub(crate) qualifiers: Names,
    pub(crate) event_fields: Fields,
    /// First slot of each event field's block.
    pub(crate) event_field_start: Column<u32>,
    pub(crate) object_fields: Fields,
    pub(crate) event_values: Values,
    pub(crate) histories: Histories,
    /// Removes a temporary store when the last clone of the log is dropped.
    _temp: Option<TempDir>,
}

/// The set A.
pub(crate) struct Activities {
    pub(crate) name: Strings,
    pub(crate) name_index: NameIndex,
    pub(crate) events: Fibres,
    pub(crate) fields: Fibres,
}

/// The set T.
pub(crate) struct OTypes {
    pub(crate) name: Strings,
    pub(crate) name_index: NameIndex,
    pub(crate) objects: Fibres,
    pub(crate) fields: Fibres,
}

/// The set E.
pub(crate) struct Events {
    pub(crate) id: Strings,
    pub(crate) id_index: NameIndex,
    pub(crate) time: Column<i64>,
    pub(crate) activity: Column<u32>,
    pub(crate) rank: Column<u32>,
    pub(crate) links: Fibres,
}

/// The set O.
pub(crate) struct Objects {
    pub(crate) id: Strings,
    pub(crate) id_index: NameIndex,
    pub(crate) otype: Column<u32>,
    pub(crate) links: Fibres,
    /// `event` of each link, in the order of the `links` fibres.
    pub(crate) link_event: Column<u32>,
    pub(crate) out: Fibres,
    pub(crate) into: Fibres,
    /// `source` of each relation, in the order of the `into` fibres.
    pub(crate) in_source: Column<u32>,
}

/// The set H of object values, see `object_values/` above.
pub(crate) struct Histories {
    /// Per object field: slot of entry h is `h + shift` (wrapping), in the
    /// field's type column.
    pub(crate) shift: Column<u32>,
    /// Per object field: its first word in `occupied`, or NONE if the
    /// field is dense (a pair of bounds for every object).
    pub(crate) words: Column<u32>,
    /// Per object field: the index of its first pair of bounds.
    pub(crate) base: Column<u64>,
    /// Per sparse field, one bit per object of its type (by rank): has
    /// values.
    pub(crate) occupied: Column<u64>,
    /// Set bits before each word within its field.
    pub(crate) before: Column<u32>,
    /// Per pair k: initial values at `bounds[2k]..bounds[2k+1]`, dated ones
    /// up to `bounds[2k+2]`.
    pub(crate) bounds: Column<u32>,
    pub(crate) at: Column<i64>,
    pub(crate) values: Values,
}

/// The set L of event–object links.
pub(crate) struct Links {
    pub(crate) event: Column<u32>,
    pub(crate) object: Column<u32>,
    pub(crate) qualifier: Column<u32>,
}

/// The set R of object–object relations.
pub(crate) struct Relations {
    pub(crate) source: Column<u32>,
    pub(crate) target: Column<u32>,
    pub(crate) qualifier: Column<u32>,
}

/// A set that is nothing but its names, such as the qualifiers used.
pub(crate) struct Names {
    pub(crate) name: Strings,
    pub(crate) name_index: NameIndex,
}

/// Marks an absent optional position, such as a link without qualifier.
pub(crate) const NONE: u32 = u32::MAX;

impl Snapshot {
    /// Maps an existing persistent store without taking ownership of its directory.
    ///
    /// The caller relies on the file integrity contract of [`crate::OCEL::open`].
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        Self::open_with(dir, None)
    }

    /// Checks name indexes, fibres, endpoints, ordering and assignment ranges.
    ///
    /// Run after opening all columns. Some checks require full scans or
    /// temporary membership arrays. [`VERIFY`] controls these additional checks.
    fn check(&self, dir: &Path) -> io::Result<()> {
        let (na, nt) = (self.activities.name.len(), self.otypes.name.len());
        let (ne, no) = (self.events.id.len(), self.objects.id.len());
        let path = |p: &str| dir.join(p);

        // Names and IDs.
        let a = &self.activities;
        a.name_index
            .check(&a.name, &path("activities/name.index"))?;
        let t = &self.otypes;
        t.name_index.check(&t.name, &path("otypes/name.index"))?;
        let e = &self.events;
        e.id_index.check(&e.id, &path("events/id.index"))?;
        let o = &self.objects;
        o.id_index.check(&o.id, &path("objects/id.index"))?;
        let q = &self.qualifiers;
        q.name_index
            .check(&q.name, &path("qualifiers/name.index"))?;

        // Arrows into A, T, E and O, through their fibres.
        a.events
            .check(e.activity.as_slice(), na, &path("activities/events"))?;
        t.objects
            .check(o.otype.as_slice(), nt, &path("otypes/objects"))?;
        e.links
            .check(self.links.event.as_slice(), ne, &path("events/links"))?;
        o.links
            .check(self.links.object.as_slice(), no, &path("objects/links"))?;
        o.out
            .check(self.relations.source.as_slice(), no, &path("objects/out"))?;
        o.into
            .check(self.relations.target.as_slice(), no, &path("objects/in"))?;
        a.fields.check(
            self.event_fields.owner.as_slice(),
            na,
            &path("activities/fields"),
        )?;
        t.fields.check(
            self.object_fields.owner.as_slice(),
            nt,
            &path("otypes/fields"),
        )?;
        self.event_fields
            .check_names(&a.fields, na, &path("event_fields"))?;
        self.object_fields
            .check_names(&t.fields, nt, &path("object_fields"))?;

        // Qualifiers: a position in Q or none.
        let nq = q.name.len() as u32;
        for (column, p) in [
            (&self.links.qualifier, "links/qualifier"),
            (&self.relations.qualifier, "relations/qualifier"),
        ] {
            if column.as_slice().iter().any(|&x| x != NONE && x >= nq) {
                return Err(invalid(&path(p), "qualifier out of range"));
            }
        }

        // E in time order; rank is the place in the activity's fibre.
        if !e.time.as_slice().is_sorted() {
            return Err(invalid(
                &path("events/time"),
                "events are not in time order",
            ));
        }
        let rank = e.rank.as_slice();
        for y in 0..na as u32 {
            if a.events
                .get::<E>(y)
                .enumerate()
                .any(|(k, x)| rank[x.pos() as usize] as usize != k)
            {
                return Err(invalid(
                    &path("events/rank"),
                    "rank does not match the activity",
                ));
            }
        }

        // The redundant columns repeat their source in fibre order.
        let repeats = |copy: &[u32], of: &[u32], members: Option<&[u32]>| {
            copy.iter()
                .enumerate()
                .all(|(k, &x)| of[members.map_or(k, |m| m[k] as usize)] == x)
        };
        if !repeats(
            o.link_event.as_slice(),
            self.links.event.as_slice(),
            o.links.members(),
        ) {
            return Err(invalid(
                &path("objects/links.event"),
                "does not repeat links/event",
            ));
        }
        if !repeats(
            o.in_source.as_slice(),
            self.relations.source.as_slice(),
            o.into.members(),
        ) {
            return Err(invalid(
                &path("objects/in.source"),
                "does not repeat relations/source",
            ));
        }

        // Event values: each field's block lies in its type column.
        let fields = &self.event_fields;
        for f in 0..fields.name.len() as u32 {
            let size = a.events.span(fields.owner.get(f)).len() as u64;
            let end = u64::from(self.event_field_start.get(f)) + size;
            if end > self.event_values.len(fields.data_type(f)) as u64 {
                return Err(invalid(&path("event_fields/start"), "block out of range"));
            }
        }
        self.check_histories(dir)
    }

    /// Checks that every history can be addressed through its field and rank.
    ///
    /// Dense fields have a pair of boundaries per object. Sparse fields have
    /// one pair per set bit, and each prefix count must agree with the words
    /// already visited. Both layouts share a final sentinel. Dated ranges must
    /// be sorted and lie within the field's typed value column.
    fn check_histories(&self, dir: &Path) -> io::Result<()> {
        let hs = &self.histories;
        let fields = &self.object_fields;
        let (occupied, bounds) = (hs.occupied.as_slice(), hs.bounds.as_slice());
        let bad = |why| Err(invalid(&dir.join("object_values"), why));
        if !bounds.is_sorted() || bounds[0] != 0 || bounds[bounds.len() - 1] as usize != hs.at.len()
        {
            return bad("bounds are not ascending over H");
        }
        let (mut word, mut pair) = (0usize, 0u64);
        for f in 0..fields.name.len() as u32 {
            if hs.base.get(f) != pair {
                return bad("pairs of bounds are not back to back");
            }
            let objects = self.otypes.objects.span(fields.owner.get(f)).len();
            let pairs = if hs.words.get(f) == NONE {
                objects as u64
            } else {
                if hs.words.get(f) as usize != word {
                    return bad("occupancy words are not back to back");
                }
                let end = word + objects.div_ceil(64);
                let Some(words) = occupied.get(word..end) else {
                    return bad("occupancy words out of range");
                };
                if !objects.is_multiple_of(64) && words[words.len() - 1] >> (objects % 64) != 0 {
                    return bad("occupancy bit beyond the objects of the type");
                }
                let mut count = 0u32;
                for (w, bits) in words.iter().enumerate() {
                    if hs.before.as_slice()[word + w] != count {
                        return bad("before is not the running count of occupied");
                    }
                    count += bits.count_ones();
                }
                word = end;
                u64::from(count)
            };
            let Some(&last) = bounds.get(2 * (pair + pairs) as usize) else {
                return bad("bounds of wrong length");
            };
            let first = bounds[2 * pair as usize];
            let slot = first.wrapping_add(hs.shift.get(f));
            if u64::from(slot) + u64::from(last - first) > hs.values.len(fields.data_type(f)) as u64
            {
                return bad("field block out of its type column");
            }
            pair += pairs;
        }
        if word != occupied.len() || 2 * pair as usize + 1 != bounds.len() {
            return bad("history columns of wrong length");
        }
        let at = hs.at.as_slice();
        for k in 0..pair as usize {
            if !at[bounds[2 * k + 1] as usize..bounds[2 * k + 2] as usize].is_sorted() {
                return bad("a history is not in time order");
            }
        }
        Ok(())
    }

    /// Opens all mappings before returning a snapshot.
    ///
    /// A temporary store transfers its directory guard here. The guard remains
    /// alive until the last shared snapshot is dropped. After opening, no string
    /// lookup or traversal consults a path again.
    fn open_with(dir: &Path, temp: Option<TempDir>) -> io::Result<Self> {
        let manifest = dir.join("manifest");
        if fs::read_to_string(&manifest)? != MANIFEST {
            return Err(invalid(
                &manifest,
                "not an oceldb store of format version 2",
            ));
        }
        let a = dir.join("activities");
        let activities = Activities {
            name: Strings::open(&a, "name")?,
            name_index: NameIndex::open(&a.join("name.index"))?,
            events: Fibres::open(&a, "events")?,
            fields: Fibres::open(&a, "fields")?,
        };
        let t = dir.join("otypes");
        let otypes = OTypes {
            name: Strings::open(&t, "name")?,
            name_index: NameIndex::open(&t.join("name.index"))?,
            objects: Fibres::open(&t, "objects")?,
            fields: Fibres::open(&t, "fields")?,
        };
        let e = dir.join("events");
        let events = Events {
            id: Strings::open(&e, "id")?,
            id_index: NameIndex::open(&e.join("id.index"))?,
            time: Column::open(&e.join("time"))?,
            activity: Column::open(&e.join("activity"))?,
            rank: Column::open(&e.join("rank"))?,
            links: Fibres::open(&e, "links")?,
        };
        let o = dir.join("objects");
        let objects = Objects {
            id: Strings::open(&o, "id")?,
            id_index: NameIndex::open(&o.join("id.index"))?,
            otype: Column::open(&o.join("otype"))?,
            links: Fibres::open(&o, "links")?,
            link_event: Column::open(&o.join("links.event"))?,
            out: Fibres::open(&o, "out")?,
            into: Fibres::open(&o, "in")?,
            in_source: Column::open(&o.join("in.source"))?,
        };
        let l = dir.join("links");
        let links = Links {
            event: Column::open(&l.join("event"))?,
            object: Column::open(&l.join("object"))?,
            qualifier: Column::open(&l.join("qualifier"))?,
        };
        let r = dir.join("relations");
        let relations = Relations {
            source: Column::open(&r.join("source"))?,
            target: Column::open(&r.join("target"))?,
            qualifier: Column::open(&r.join("qualifier"))?,
        };
        let q = dir.join("qualifiers");
        let qualifiers = Names {
            name: Strings::open(&q, "name")?,
            name_index: NameIndex::open(&q.join("name.index"))?,
        };
        let event_fields = Fields::open(&dir.join("event_fields"))?;
        let event_field_start = Column::open(&dir.join("event_fields").join("start"))?;
        let object_fields = Fields::open(&dir.join("object_fields"))?;
        let event_values = Values::open(&dir.join("event_values"))?;
        let ov = dir.join("object_values");
        let histories = Histories {
            shift: Column::open(&dir.join("object_fields").join("shift"))?,
            words: Column::open(&dir.join("object_fields").join("words"))?,
            base: Column::open(&dir.join("object_fields").join("base"))?,
            occupied: Column::open(&ov.join("occupied"))?,
            before: Column::open(&ov.join("before"))?,
            bounds: Column::open(&ov.join("bounds"))?,
            at: Column::open(&ov.join("at"))?,
            values: Values::open(&ov)?,
        };
        let n = object_fields.name.len();
        if histories.shift.len() != n || histories.words.len() != n || histories.base.len() != n {
            return Err(invalid(
                &dir.join("object_fields"),
                "columns of different lengths",
            ));
        }
        let hs = &histories;
        if hs.before.len() != hs.occupied.len() || hs.bounds.len() % 2 != 1 {
            return Err(invalid(&ov, "columns of different lengths"));
        }
        if event_field_start.len() != event_fields.name.len() {
            return Err(invalid(
                &dir.join("event_fields"),
                "columns of different lengths",
            ));
        }
        let n = events.id.len();
        if events.time.len() != n || events.activity.len() != n || events.rank.len() != n {
            return Err(invalid(&e, "columns of different lengths"));
        }
        if objects.otype.len() != objects.id.len() || objects.link_event.len() != links.event.len()
        {
            return Err(invalid(&o, "columns of different lengths"));
        }
        let n = links.event.len();
        if links.object.len() != n || links.qualifier.len() != n {
            return Err(invalid(&l, "columns of different lengths"));
        }
        let n = relations.source.len();
        if relations.target.len() != n
            || relations.qualifier.len() != n
            || objects.in_source.len() != n
        {
            return Err(invalid(&r, "columns of different lengths"));
        }
        let snapshot = Self {
            activities,
            otypes,
            events,
            objects,
            links,
            relations,
            qualifiers,
            event_fields,
            event_field_start,
            object_fields,
            event_values,
            histories,
            _temp: temp,
        };
        if VERIFY {
            snapshot.check(dir)?;
        }
        Ok(snapshot)
    }
}

/// The number of times in sorted `at` that are at most `time`.
///
/// Short histories are counted with a plain filter: it has no chain of
/// dependent loads, vectorizes, and reads memory front to back. A binary
/// search waits for each probe before it can load the next, which costs
/// more than the comparisons it saves until histories get long.
#[inline]
fn count_at_most(at: &[i64], time: i64) -> usize {
    if at.len() <= 128 {
        at.iter().map(|&t| usize::from(t <= time)).sum()
    } else {
        at.partition_point(|&t| t <= time)
    }
}
