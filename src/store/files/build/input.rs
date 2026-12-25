//! [`Input`]: everything given to the builder, collected until `build`.
//!
//! Names (activities, object types, fields, qualifiers) go into small
//! catalogs. Records, links, relations and values become fixed-width rows
//! in one [`Sorter`] per kind, their strings go to the [`Heap`]. After
//! every row the buffers are kept within the memory limit together.

use std::io;

use bytemuck::Zeroable;

use super::BuildError;
use super::catalog::{Catalog, FieldDecls};
use super::external::{Buffer, Heap, Sorter, Spill, Str};
use super::rows::{EdgeIn, EventIn, EventValueIn, ObjectIn, ObjectValueIn, Val};
use crate::store::column::NONE;
use crate::{DataType, EffectiveTime, Timestamp, Value};

/// The default memory limit: 1 GiB.
pub(crate) const MEMORY: usize = 1 << 30;

/// One sorter per row kind, ordered for its first consumer.
pub(crate) struct Rows {
    /// By (time, input).
    pub(crate) events: Sorter<EventIn>,
    /// By (object type, input).
    pub(crate) objects: Sorter<ObjectIn>,
    /// By (event ID hash, input), for the join with the event IDs.
    pub(crate) links: Sorter<EdgeIn>,
    /// By (source ID hash, input), for the join with the object IDs.
    pub(crate) relations: Sorter<EdgeIn>,
    /// By (event ID hash, input), for the join with the event IDs.
    pub(crate) event_values: Sorter<EventValueIn>,
    /// By (object ID hash, input), for the join with the object IDs.
    pub(crate) object_values: Sorter<ObjectValueIn>,
}

impl Rows {
    /// Initializes the six row streams before the first sequence number is assigned.
    fn new(budget: usize) -> Self {
        Self {
            events: Sorter::new("events", budget),
            objects: Sorter::new("objects", budget),
            links: Sorter::new("links", budget),
            relations: Sorter::new("relations", budget),
            event_values: Sorter::new("event_values", budget),
            object_values: Sorter::new("object_values", budget),
        }
    }

    /// Every sorter, to measure, spill or budget them alike.
    pub(crate) fn buffers(&mut self) -> [&mut dyn Buffer; 6] {
        [
            &mut self.events,
            &mut self.objects,
            &mut self.links,
            &mut self.relations,
            &mut self.event_values,
            &mut self.object_values,
        ]
    }

    /// The number of rows of the largest kind.
    pub(crate) fn most(&self) -> u64 {
        [
            self.events.pushed(),
            self.objects.pushed(),
            self.links.pushed(),
            self.relations.pushed(),
            self.event_values.pushed(),
            self.object_values.pushed(),
        ]
        .into_iter()
        .max()
        .unwrap_or(0)
    }
}

/// Everything given to the builder so far.
pub(crate) struct Input {
    /// The memory limit for all buffers together.
    pub(crate) memory: usize,
    /// Leave out dangling references and second event values, and count them.
    pub(crate) skip_invalid: bool,
    pub(crate) spill: Spill,
    pub(crate) heap: Heap,
    pub(crate) rows: Rows,
    pub(crate) activities: Catalog,
    pub(crate) otypes: Catalog,
    pub(crate) event_fields: FieldDecls,
    pub(crate) object_fields: FieldDecls,
    /// Names of fields that values are given for, resolved at `build`.
    pub(crate) field_names: Catalog,
    pub(crate) link_qualifiers: Catalog,
    pub(crate) relation_qualifiers: Catalog,
}

impl Default for Input {
    fn default() -> Self {
        Self {
            memory: MEMORY,
            skip_invalid: false,
            spill: Spill::new(),
            heap: Heap::new(MEMORY),
            rows: Rows::new(MEMORY),
            activities: Catalog::default(),
            otypes: Catalog::default(),
            event_fields: FieldDecls::default(),
            object_fields: FieldDecls::default(),
            field_names: Catalog::default(),
            link_qualifiers: Catalog::default(),
            relation_qualifiers: Catalog::default(),
        }
    }
}

impl Input {
    /// Sets the memory limit. Every buffer may use all of it on its own;
    /// [`balance`](Self::balance) keeps their sum within it.
    pub(crate) fn set_memory(&mut self, bytes: usize) {
        self.memory = bytes;
        self.heap.set_budget(bytes);
        for buffer in self.rows.buffers() {
            buffer.set_budget(bytes);
        }
    }

    /// Spills the largest buffer until all of them together hold at most
    /// half the limit: sorting a buffer before it goes to disk copies it
    /// once more. Sharing one limit lets a log of mostly one kind of row
    /// use all of it.
    pub(crate) fn balance(&mut self) -> io::Result<()> {
        while self.held() > self.memory / 2 {
            let heap = self.heap.bytes();
            let rows = self.rows.buffers();
            let largest = rows.into_iter().max_by_key(|b| b.bytes());
            match largest {
                Some(rows) if rows.bytes() > heap => rows.spill_now(&mut self.spill)?,
                _ => self.heap.spill_now(&mut self.spill)?,
            }
        }
        Ok(())
    }

    /// Bytes held in memory by all buffers.
    fn held(&mut self) -> usize {
        let rows: usize = self.rows.buffers().iter().map(|b| b.bytes()).sum();
        rows + self.heap.bytes()
    }

    /// Interns the activity before resolving its field in declaration order.
    pub(crate) fn declare_event_field(
        &mut self,
        activity: &str,
        name: &str,
        data_type: DataType,
    ) -> Result<(), BuildError> {
        let owner = self.activities.intern(activity);
        self.event_fields.declare(owner, name, data_type)
    }

    /// Registers a field in the namespace of one object type.
    pub(crate) fn declare_object_field(
        &mut self,
        otype: &str,
        name: &str,
        data_type: DataType,
    ) -> Result<(), BuildError> {
        let owner = self.otypes.intern(otype);
        self.object_fields.declare(owner, name, data_type)
    }

    /// Captures the event's time and insertion sequence before sorting.
    pub(crate) fn event(&mut self, id: &str, activity: &str, time: Timestamp) -> io::Result<()> {
        let row = EventIn {
            time: time.as_unix_micros(),
            seq: self.rows.events.next_seq(),
            id: self.heap.push(id),
            activity: self.activities.intern(activity),
            _pad: 0,
        };
        self.rows.events.push(row, &mut self.spill)
    }

    /// Captures the object's insertion sequence within the input stream.
    pub(crate) fn object(&mut self, id: &str, otype: &str) -> io::Result<()> {
        let row = ObjectIn {
            seq: self.rows.objects.next_seq(),
            id: self.heap.push(id),
            otype: self.otypes.intern(otype),
            _pad: 0,
        };
        self.rows.objects.push(row, &mut self.spill)
    }

    /// Buffers event and object IDs for the two endpoint joins.
    pub(crate) fn link(
        &mut self,
        event: &str,
        object: &str,
        qualifier: Option<&str>,
    ) -> io::Result<()> {
        let row = EdgeIn {
            seq: self.rows.links.next_seq(),
            from: self.heap.push(event),
            to: self.heap.push(object),
            qualifier: qualifier.map_or(NONE, |q| self.link_qualifiers.intern(q)),
            _pad: 0,
        };
        self.rows.links.push(row, &mut self.spill)
    }

    /// Buffers a directed object pair in the relation stream's own order.
    pub(crate) fn relation(
        &mut self,
        source: &str,
        target: &str,
        qualifier: Option<&str>,
    ) -> io::Result<()> {
        let row = EdgeIn {
            seq: self.rows.relations.next_seq(),
            from: self.heap.push(source),
            to: self.heap.push(target),
            qualifier: qualifier.map_or(NONE, |q| self.relation_qualifiers.intern(q)),
            _pad: 0,
        };
        self.rows.relations.push(row, &mut self.spill)
    }

    /// Interns the field name and defers owner resolution to the event ID join.
    pub(crate) fn event_value(
        &mut self,
        event: &str,
        name: &str,
        value: Value<'_>,
    ) -> io::Result<()> {
        let row = EventValueIn {
            seq: self.rows.event_values.next_seq(),
            event: self.heap.push(event),
            value: self.value(value),
            name: self.field_names.intern(name),
            _pad: 0,
        };
        self.rows.event_values.push(row, &mut self.spill)
    }

    /// An initial value holds from the smallest number on, which stands for −∞.
    pub(crate) fn object_value(
        &mut self,
        object: &str,
        name: &str,
        time: EffectiveTime,
        value: Value<'_>,
    ) -> io::Result<()> {
        let at = match time {
            EffectiveTime::Initial => i64::MIN,
            EffectiveTime::At(t) => t.as_unix_micros(),
        };
        let row = ObjectValueIn {
            seq: self.rows.object_values.next_seq(),
            at,
            object: self.heap.push(object),
            value: self.value(value),
            name: self.field_names.intern(name),
            _pad: 0,
        };
        self.rows.object_values.push(row, &mut self.spill)
    }

    /// Encodes a value inline, storing string bytes in the shared heap.
    fn value(&mut self, value: Value<'_>) -> Val {
        let text = match value {
            Value::String(s) => self.heap.push(s),
            _ => Str::zeroed(),
        };
        Val::new(value, text)
    }
}
