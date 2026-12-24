//! Where the values of the fields are.
//!
//! All values of one data type share a column, and the values of one field
//! lie next to each other in it. A place in these columns is called a slot.

use std::ops::Range;

use super::column::NONE;
use super::mapped::{Mapped, Strings};
use super::row::{ChangeRow, EventFieldRow, EventRow, ObjectFieldRow, Row};
use crate::{DataType, Timestamp, Value};

/// Slots for values of all types.
pub(super) struct Slots {
    pub(super) integer: Mapped<i64>,
    pub(super) float: Mapped<f64>,
    pub(super) boolean: Mapped<u8>,
    pub(super) string: Strings,
    pub(super) time: Mapped<i64>,
    /// One bit for each slot that has a value, by data type.
    pub(super) present: Vec<Mapped<u64>>,
}

impl Slots {
    /// The number of slots for this type.
    pub(super) fn len(&self, t: DataType) -> usize {
        match t {
            DataType::Integer => self.integer.len(),
            DataType::Float => self.float.len(),
            DataType::Boolean => self.boolean.len(),
            DataType::String => self.string.len(),
            DataType::Time => self.time.len(),
        }
    }

    /// The value in a slot, if there is one.
    #[inline]
    fn get(&self, t: DataType, slot: u32) -> Option<Value<'_>> {
        has_bit(&self.present[t as usize], slot).then(|| self.read(t, slot))
    }

    /// The value in a slot that is known to have one.
    #[inline]
    fn read(&self, t: DataType, slot: u32) -> Value<'_> {
        let i = slot as usize;
        match t {
            DataType::Integer => Value::Integer(self.integer[i]),
            DataType::Float => Value::Float(self.float[i]),
            DataType::Boolean => Value::Boolean(self.boolean[i] != 0),
            DataType::String => Value::String(self.string.get(slot)),
            DataType::Time => Value::Time(Timestamp::from_unix_micros(self.time[i])),
        }
    }
}

#[inline(always)]
fn has_bit(words: &[u64], i: u32) -> bool {
    words[i as usize / 64] >> (i % 64) & 1 == 1
}

/// The values of events. Each field has a slot for every event of its
/// activity.
pub(super) struct EventValues {
    /// The first slot of each field.
    pub(super) start: Mapped<u32>,
    /// The place of each event among those of its activity.
    pub(super) rank: Mapped<u32>,
    pub(super) slots: Slots,
}

impl EventValues {
    #[inline(always)]
    pub(super) fn get(&self, e: EventRow, f: EventFieldRow, t: DataType) -> Option<Value<'_>> {
        let slot = self.start[f.index()] + self.rank[e.index()];
        self.slots.get(t, slot)
    }
}

/// The values of objects and where the history of each one starts.
///
/// The changes are sorted by field, object and time. So the history of one
/// field of one object is a range of them. Fields that few objects have only
/// list those that do.
pub(super) struct ObjectValues {
    /// The first history of each field in `starts`.
    pub(super) base: Mapped<u64>,
    /// The first word of each field in `occupied`, or [`NONE`] if `starts`
    /// has an entry for every object of the type.
    pub(super) words: Mapped<u32>,
    /// One bit for each object of the type: has it a history?
    pub(super) occupied: Mapped<u64>,
    /// How many bits of the field are set before each word.
    pub(super) before: Mapped<u32>,
    /// Each history ends where the next one starts.
    pub(super) starts: Mapped<ChangeRow>,
    /// Leads from a change to its slot, `row + shift`, for each field.
    pub(super) shift: Mapped<u32>,
    pub(super) slots: Slots,
}

impl ObjectValues {
    /// The history of an object, which is given by its place in its type.
    #[inline(always)]
    pub(super) fn history(&self, f: ObjectFieldRow, rank: u32) -> Range<ChangeRow> {
        let place = match self.words[f.index()] {
            NONE => rank,
            first => {
                let (word, bit) = ((first + rank / 64) as usize, rank % 64);
                let bits = self.occupied[word];
                if bits >> bit & 1 == 0 {
                    return ChangeRow::at(0)..ChangeRow::at(0);
                }
                self.before[word] + (bits & ((1 << bit) - 1)).count_ones()
            }
        };
        let place = self.base[f.index()] as usize + place as usize;
        let ends = &self.starts[place..][..2];
        ends[0]..ends[1]
    }

    #[inline(always)]
    pub(super) fn get(&self, row: ChangeRow, f: ObjectFieldRow, t: DataType) -> Value<'_> {
        self.slots
            .read(t, row.pos().wrapping_add(self.shift[f.index()]))
    }
}
