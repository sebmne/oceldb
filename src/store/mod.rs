//! The tables of a log, which everything else reads.
//!
//! The [`Store`] has one field for each table, and a table one for each
//! column. The columns lie in mapped files, so `store.events.time.get(row)`
//! is a read from memory.
//!
//! | File          | Role                                               |
//! |---------------|----------------------------------------------------|
//! | `mod.rs`      | the `Store` and the values of fields               |
//! | `tables.rs`   | which columns and groups each table has            |
//! | `row.rs`      | one number type for each table                     |
//! | `column.rs`   | a column, and the rows that belong to another row  |
//! | `names.rs`    | texts that find their row                          |
//! | `values.rs`   | where the values of the fields are                 |
//! | `mapped.rs`   | slices and texts in mapped files, all `unsafe` code|
//! | [`files`]     | the files: format, opening, checking and writing   |
//!
//! Only [`files`] knows which files there are and what is in them. It fills
//! the tables, and the code here never sees a path.

mod column;
mod files;
mod mapped;
mod names;
mod row;
mod tables;
mod values;

use std::ops::Range;

use tempfile::TempDir;

use crate::{Timestamp, Value};
pub use files::BuildError;
pub(crate) use files::{Findings, Input};
#[cfg(any(feature = "json", feature = "xml"))]
pub(crate) use mapped::Mapped;
use names::Names;
pub(crate) use row::*;
pub(crate) use tables::Fields;
use tables::{Changes, Events, Links, Objects, Relations};
use values::{EventValues, ObjectValues};

/// All tables of a log.
pub(crate) struct Store {
    pub(crate) activities: Names<ActivityRow>,
    pub(crate) otypes: Names<OTypeRow>,
    pub(crate) qualifiers: Names<QualifierRow>,
    pub(crate) events: Events,
    pub(crate) objects: Objects,
    pub(crate) links: Links,
    pub(crate) relations: Relations,
    pub(crate) event_fields: Fields<ActivityRow, EventFieldRow>,
    pub(crate) object_fields: Fields<OTypeRow, ObjectFieldRow>,
    pub(crate) changes: Changes,
    event_values: EventValues,
    object_values: ObjectValues,
    /// Deletes the files of a temporary log when it is dropped.
    _temporary: Option<TempDir>,
}

impl Store {
    /// The value of a field of the event's activity, if it has one.
    #[inline(always)]
    pub(crate) fn event_value(&self, event: EventRow, field: EventFieldRow) -> Option<Value<'_>> {
        let data_type = self.event_fields.data_type.get(field);
        self.event_values.get(event, field, data_type)
    }

    /// The changes of a field of the object's type, ordered by time.
    #[inline(always)]
    pub(crate) fn history(&self, object: ObjectRow, field: ObjectFieldRow) -> Range<ChangeRow> {
        // Objects are sorted by type, so this is its place in the type.
        let objects = &self.objects;
        let first = objects.by_otype.get(objects.otype.get(object)).start;
        self.object_values
            .history(field, object.pos() - first.pos())
    }

    /// The value that a field gets by a change.
    #[inline(always)]
    pub(crate) fn changed_value(&self, change: ChangeRow, field: ObjectFieldRow) -> Value<'_> {
        let data_type = self.object_fields.data_type.get(field);
        self.object_values.get(change, field, data_type)
    }

    /// The last value that a field got until `time`.
    #[inline(always)]
    pub(crate) fn value_at(
        &self,
        object: ObjectRow,
        field: ObjectFieldRow,
        time: Timestamp,
    ) -> Option<Value<'_>> {
        let history = self.history(object, field);
        let first = history.start.pos();
        let (times, time) = (self.changes.time.slice(history), time.as_unix_micros());
        // Counting a short history is faster than a binary search, which
        // has to wait for each step before it can read the next time.
        let past: u32 = match times.len() {
            ..=128 => times.iter().map(|&at| u32::from(at <= time)).sum(),
            _ => times.partition_point(|&at| at <= time) as u32,
        };
        let last = ChangeRow::at(first + past.checked_sub(1)?);
        Some(self.changed_value(last, field))
    }
}
