//! Iterate over assigned fields or the history of one field.
//!
//! [`Values`] visits fields on a record. [`History`] visits assignments
//! to one object field over time. Both iterators borrow the log.

use crate::algebra::{E, FE, FO, Fibre, H, Key, Log, O};
use crate::api::field::AnyField;
use crate::{EffectiveTime, Field, OCEL, Timestamp, Value};

/// An iterator over assigned `(Field, Value)` pairs in declaration order.
///
/// [`Event::values`](crate::Event::values) reads one event.
/// [`Object::values_at`](crate::Object::values_at) reads one object's state
/// at an instant. Each step skips declarations without an applicable value.
/// Counting the results therefore requires visiting the fields.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp, Value};
///
/// let ocel = OCEL::builder()
///     .event_field("pay", "amount", DataType::Float)
///     .event_field("pay", "note", DataType::String)
///     .event("e1", "pay", Timestamp::from_unix_micros(0))
///     .event_value("e1", "amount", Value::Float(9.5))
///     .build()?;
///
/// let values: Vec<_> = ocel.event("e1").unwrap()
///     .values()
///     .map(|(field, value)| (field.name(), value))
///     .collect();
/// assert_eq!(values, [("amount", Value::Float(9.5))]);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
pub struct Values<'a> {
    ocel: &'a OCEL,
    record: Record<'a>,
}

/// The remaining declarations and the record's rank within their owner.
enum Record<'a> {
    Event {
        fields: Fibre<'a, FE>,
        event: Key<E>,
    },
    Object {
        fields: Fibre<'a, FO>,
        object: Key<O>,
        time: Timestamp,
    },
}

impl<'a> Values<'a> {
    /// The fields of the event's activity.
    #[inline]
    pub(crate) fn of_event(ocel: &'a OCEL, event: Key<E>) -> Self {
        let fields = ocel.log.event_fields.owner.fibre(ocel.log.activity(event));
        let record = Record::Event { fields, event };
        Self { ocel, record }
    }

    /// Fixes one query time for all fields of the object.
    #[inline]
    pub(crate) fn of_object(ocel: &'a OCEL, object: Key<O>, time: Timestamp) -> Self {
        let fields = ocel.log.object_fields.owner.fibre(ocel.log.otype(object));
        let record = Record::Object {
            fields,
            object,
            time,
        };
        Self { ocel, record }
    }
}

impl<'a> Iterator for Values<'a> {
    type Item = (Field<'a>, Value<'a>);

    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        let log = &self.ocel.log;
        let (key, value) = match &mut self.record {
            Record::Event { fields, event } => loop {
                let f = fields.next()?;
                if let Some(v) = log.event_value(*event, f) {
                    break (AnyField::Event(f), v);
                }
            },
            Record::Object {
                fields,
                object,
                time,
            } => loop {
                let f = fields.next()?;
                if let Some(v) = log.value_at(*object, f, *time) {
                    break (AnyField::Object(f), v);
                }
            },
        };
        let field = Field {
            ocel: self.ocel,
            key,
        };
        Some((field, value))
    }
}

/// An iterator over `(EffectiveTime, Value)` pairs for one object field.
///
/// [`Object::history`](crate::Object::history) yields initial assignments
/// first and dated assignments in chronological order. Ties follow insertion
/// order. [`Object::value_at`](crate::Object::value_at) selects the last
/// applicable entry.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp, Value};
///
/// let at = Timestamp::from_unix_micros(20);
/// let ocel = OCEL::builder()
///     .object_field("order", "status", DataType::String)
///     .object("o1", "order")
///     .object_value("o1", "status", at, Value::String("paid"))
///     .object_value("o1", "status", at, Value::String("refunded"))
///     .build()?;
/// let order = ocel.object("o1").expect("order added above");
/// assert_eq!(order.history("status")?.len(), 2);
/// assert_eq!(order.value_at("status", at)?, Some(Value::String("refunded")));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct History<'a> {
    pub(crate) log: &'a Log,
    pub(crate) assignments: Fibre<'a, H>,
}

impl<'a> Iterator for History<'a> {
    type Item = (EffectiveTime, Value<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let h = self.assignments.next()?;
        Some((self.log.at(h), self.log.object_value(h)))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.assignments.size_hint()
    }
}

impl ExactSizeIterator for History<'_> {}
