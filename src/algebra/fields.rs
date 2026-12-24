//! The declared fields and where the store keeps their values.
//!
//! The values of one field lie next to each other, so a query on one field
//! reads nothing else.

use std::io;
use std::path::Path;

use super::func::Data;
use super::{A, E, FE, FO, H, Interval, Key, Log, Monotone, T};
use crate::store::{Column, NONE, Strings, VERIFY, Values, invalid};
use crate::{DataType, Value};

/// The declared fields of all activities, `F_E`, or of all object types,
/// `F_O`.
pub(crate) struct Fields<F, X> {
    pub(crate) owner: Monotone<F, X>,
    pub(crate) data_type: Data<F, DataType>,
    names: Strings,
}

impl<F, X> Fields<F, X> {
    pub(super) fn open(dir: &Path, owners: Interval<X>) -> io::Result<Self> {
        let names = Strings::open(dir, "name")?;
        let all = Interval::first(names.len());
        let fields = Self {
            owner: Monotone::open(&dir.join("owner"), all, owners)?,
            data_type: Data::open(&dir.join("type"), all)?,
            names,
        };
        let is_found = |f| fields.named(fields.owner.of(f), fields.name(f)) == Some(f);
        if VERIFY && !all.iter().all(is_found) {
            return Err(invalid(dir, "a field name occurs twice on one owner"));
        }
        Ok(fields)
    }

    /// The name of a field. Only the fields of one owner have different
    /// names.
    #[inline]
    pub(crate) fn name(&self, f: Key<F>) -> &str {
        self.names.get(f.pos())
    }

    /// The field with this name of an activity or an object type. They have
    /// few fields, so a scan beats a hash table.
    #[inline(always)]
    pub(crate) fn named(&self, owner: Key<X>, name: &str) -> Option<Key<F>> {
        self.owner.fibre(owner).find(|&f| self.name(f) == name)
    }
}

/// The two sets whose elements have fields: activities and object types.
pub(crate) trait Owner: Sized {
    type Field;

    fn fields(log: &Log) -> &Fields<Self::Field, Self>;
}

impl Owner for A {
    type Field = FE;

    #[inline(always)]
    fn fields(log: &Log) -> &Fields<FE, A> {
        &log.event_fields
    }
}

impl Owner for T {
    type Field = FO;

    #[inline(always)]
    fn fields(log: &Log) -> &Fields<FO, T> {
        &log.object_fields
    }
}

/// `V`, the values of the events.
///
/// Each field has a slot for every event of its activity. A bit says
/// whether the event has a value there.
pub(super) struct EventValues {
    /// The first slot of each field.
    start: Column<u32>,
    /// The place of each event among those of its activity.
    rank: Column<u32>,
    values: Values,
}

impl EventValues {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        Ok(Self {
            start: Column::open(&dir.join("event_fields/start"))?,
            rank: Column::open(&dir.join("events/rank"))?,
            values: Values::open(&dir.join("event_values"))?,
        })
    }

    #[inline(always)]
    pub(super) fn get(&self, e: Key<E>, f: Key<FE>, t: DataType) -> Option<Value<'_>> {
        let slot = self.start.get(f.pos()) + self.rank.get(e.pos());
        self.values.get(t, slot)
    }

    pub(super) fn check(&self, log: &Log, dir: &Path) -> io::Result<()> {
        let (fields, count) = (&log.event_fields, log.events.len());
        if [self.start.len(), self.rank.len()] != [fields.owner.domain().len(), count] {
            return Err(invalid(dir, "event values without a field or an event"));
        }
        if !VERIFY {
            return Ok(());
        }
        let is_rank = |(rank, e): (u32, Key<E>)| self.rank.get(e.pos()) == rank;
        if !(log.activities.iter()).all(|a| (0..).zip(log.activity.fibre(a)).all(is_rank)) {
            return Err(invalid(dir, "rank does not match the activity"));
        }
        let is_inside = |f: Key<FE>| {
            let events = log.activity.fibre(fields.owner.of(f)).len();
            let end = self.start.get(f.pos()) as usize + events;
            end <= self.values.len(fields.data_type.of(f))
        };
        match fields.owner.domain().iter().all(is_inside) {
            true => Ok(()),
            false => Err(invalid(dir, "event values out of range")),
        }
    }
}

/// `H`, the values of the objects over time.
///
/// `H` is sorted by field, object and time. So the history of one field of
/// one object is an interval, and `starts` holds where each one begins.
/// Fields that few objects have only list those that do.
pub(super) struct Histories {
    /// The first history of each field in `starts`.
    base: Column<u64>,
    /// The first word of each field in `occupied`, or [`NONE`] if `starts`
    /// has an entry for every object of the type.
    words: Column<u32>,
    /// One bit for each object of the type: has it a history?
    occupied: Column<u64>,
    /// How many bits of the field are set before each word.
    before: Column<u32>,
    /// Each history ends where the next one starts.
    starts: Column<u32>,
    /// Leads from an assignment to its slot, `h + shift`, for each field.
    shift: Column<u32>,
    values: Values,
}

impl Histories {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        let (fields, values) = (dir.join("object_fields"), dir.join("object_values"));
        Ok(Self {
            base: Column::open(&fields.join("base"))?,
            words: Column::open(&fields.join("words"))?,
            occupied: Column::open(&values.join("occupied"))?,
            before: Column::open(&values.join("before"))?,
            starts: Column::open(&values.join("starts"))?,
            shift: Column::open(&fields.join("shift"))?,
            values: Values::open(&values)?,
        })
    }

    /// The history of an object, which is given by its place in its type.
    #[inline(always)]
    pub(super) fn get(&self, f: Key<FO>, rank: u32) -> Interval<H> {
        let place = match self.words.get(f.pos()) {
            NONE => rank,
            first => {
                let (word, bit) = (first + rank / 64, rank % 64);
                let bits = self.occupied.get(word);
                if bits >> bit & 1 == 0 {
                    return Interval::first(0);
                }
                self.before.get(word) + (bits & ((1 << bit) - 1)).count_ones()
            }
        };
        let place = self.base.get(f.pos()) as usize + place as usize;
        let ends = &self.starts.as_slice()[place..][..2];
        Interval::new(ends[0]..ends[1])
    }

    #[inline(always)]
    pub(super) fn value(&self, h: Key<H>, f: Key<FO>, t: DataType) -> Value<'_> {
        let slot = h.pos().wrapping_add(self.shift.get(f.pos()));
        self.values.read(t, slot)
    }

    pub(super) fn check(&self, log: &Log, dir: &Path) -> io::Result<()> {
        let all = log.object_fields.owner.domain();
        if [self.base.len(), self.words.len(), self.shift.len()] != [all.len(); 3]
            || self.occupied.len() != self.before.len()
            || self.starts.len() == 0
        {
            return Err(invalid(dir, "histories without a field"));
        }
        match VERIFY.then(|| self.find_error(log)).flatten() {
            Some(error) => Err(invalid(&dir.join("object_values"), error)),
            None => Ok(()),
        }
    }

    fn find_error(&self, log: &Log) -> Option<&'static str> {
        let (fields, starts) = (&log.object_fields, self.starts.as_slice());
        let ends = (starts[0] as usize, starts[starts.len() - 1] as usize);
        if !starts.is_sorted() || ends != (0, log.assignments.len()) {
            return Some("the histories are not one after the other");
        }
        // The histories and words of the fields before.
        let (mut histories, mut words) = (0, 0);
        for f in fields.owner.domain().iter() {
            let objects = log.otype.interval(fields.owner.of(f));
            if self.base.get(f.pos()) != histories {
                return Some("the fields are not one after the other");
            }
            histories += match self.words.get(f.pos()) {
                NONE => objects.len() as u64,
                first => {
                    let range = words..words + objects.len().div_ceil(64);
                    let Some(occupied) = self.occupied.as_slice().get(range.clone()) else {
                        return Some("no bits for some objects");
                    };
                    let mut count = 0;
                    for (&bits, &before) in occupied.iter().zip(&self.before.as_slice()[range]) {
                        if before != count {
                            return Some("before is not the running count of occupied");
                        }
                        count += bits.count_ones();
                    }
                    let last = occupied
                        .last()
                        .map_or(0, |bits| bits >> 1 >> ((objects.len() - 1) % 64));
                    if first as usize != words || last != 0 {
                        return Some("bits of other objects");
                    }
                    words += occupied.len();
                    u64::from(count)
                }
            };
            if histories as usize >= starts.len() {
                return Some("no start for some histories");
            }
            for (rank, o) in (0..).zip(objects.iter()) {
                let history = self.get(f, rank);
                let belongs = |h| log.for_object.of(h) == o && log.object_field.of(h) == f;
                if !history.iter().all(belongs) || !log.at.slice(history).is_sorted() {
                    return Some("a history is not that of its object, ordered by time");
                }
            }
            let slots = self.values.len(fields.data_type.of(f)) as u32;
            let mut ends = log.object_field.interval(f).last().into_iter();
            if ends.any(|h| h.pos().wrapping_add(self.shift.get(f.pos())) >= slots) {
                return Some("values out of their column");
            }
        }
        match (histories as usize + 1, words) == (starts.len(), self.occupied.len()) {
            true => None,
            false => Some("histories without a field"),
        }
    }
}
