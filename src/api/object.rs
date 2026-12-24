//! [`Object`] and the iterator [`Objects`].

use crate::algebra::{Fibre, Key, O};
use crate::api::field::resolve;
use crate::{
    Direction, FieldError, FieldKey, History, Links, OCEL, OType, Relations, Timestamp, Value,
    Values,
};

/// An entity whose attributes can change over time, such as an order.
///
/// An object belongs to one [`OType`]. Follow [`Self::links`] to its events
/// or [`Self::relations`] to other objects. Use [`Self::value_at`] to read a
/// field at an instant and [`Self::history`] to inspect every assignment.
///
/// Obtain a handle from [`OCEL::object`], [`OCEL::objects`],
/// [`OType::objects`] or [`Link::object`](crate::Link::object).
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};
///
/// let t = Timestamp::from_unix_micros;
/// let ocel = OCEL::builder()
///     .object_field("order", "status", DataType::String)
///     .object("o1", "order")
///     .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
///     .object_value("o1", "status", t(20), Value::String("paid"))
///     .build()?;
///
/// let o1 = ocel.object("o1").unwrap();
/// assert_eq!(o1.otype().name(), "order");
/// assert_eq!(o1.value_at("status", t(10))?, Some(Value::String("open")));
/// assert_eq!(o1.value_at("status", t(20))?, Some(Value::String("paid")));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy)]
pub struct Object<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) key: Key<O>,
}

impl<'a> Object<'a> {
    /// Returns the zero-based position of this object in [`OCEL::objects`].
    ///
    /// Use `ocel.objects().nth(index)` for constant-time access within this
    /// log or any clone. The index is global even when the handle came from
    /// [`OType::objects`]. Use [`Self::id`] for references across imports.
    #[inline]
    pub fn index(self) -> usize {
        self.key.pos() as usize
    }

    /// Returns the external ID, unique among objects in this log.
    ///
    /// The string borrows the log. [`OCEL::object`] resolves it back to this object.
    #[inline]
    pub fn id(self) -> &'a str {
        self.ocel.log.object_id(self.key)
    }

    /// Returns the [`OType`] that declares this object's fields.
    ///
    /// [`OType::objects`] visits all objects with the same declaration.
    #[inline]
    pub fn otype(self) -> OType<'a> {
        OType {
            ocel: self.ocel,
            key: self.ocel.log.otype(self.key),
        }
    }

    /// Returns this object's links in the order of [`OCEL::events`].
    ///
    /// Links within one event follow insertion order. An event appears once
    /// per link, so two adjacent links can refer to the same event.
    #[inline]
    pub fn links(self) -> Links<'a> {
        let log = &self.ocel.log;
        Links {
            ocel: self.ocel,
            links: log.object.fibre(self.key).with(&log.event),
        }
    }

    /// Returns the object's relations to other objects (O2O) in one
    /// direction.
    ///
    /// [`Direction::Outgoing`] yields the relations whose source is this
    /// object, in the order they were added to the builder.
    /// [`Direction::Incoming`] yields the relations whose target is this
    /// object, ordered by source object as in [`OCEL::objects`], then in
    /// the order they were added. A relation from the object to itself
    /// appears in both directions.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{Direction, OCEL};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .relation("o1", "i1", Some("contains"))
    ///     .build()?;
    ///
    /// let o1 = ocel.object("o1").unwrap();
    /// let i1 = ocel.object("i1").unwrap();
    /// let r = o1.relations(Direction::Outgoing).next().unwrap();
    /// assert_eq!((r.source().id(), r.target().id()), ("o1", "i1"));
    /// assert_eq!(i1.relations(Direction::Incoming).len(), 1);
    /// assert_eq!(i1.relations(Direction::Outgoing).len(), 0);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn relations(self, direction: Direction) -> Relations<'a> {
        let log = &self.ocel.log;
        let relations = match direction {
            Direction::Outgoing => log.source.fibre_with_end(self.key),
            Direction::Incoming => log.target.fibre(self.key).with(&log.source),
        };
        Relations {
            ocel: self.ocel,
            relations,
        }
    }

    /// Returns the last value effective at or before `time`.
    ///
    /// An [initial value](crate::EffectiveTime::Initial) applies before the
    /// first dated change. At equal effective times the last assignment wins.
    /// Returns `Ok(None)` if the field exists but has no applicable assignment.
    ///
    /// Pass a resolved [`Field`](crate::Field) to skip the name lookup. The
    /// search examines only this object's history for that field. Short
    /// histories use a linear scan and longer ones use a binary search.
    ///
    /// # Errors
    ///
    /// Returns [`FieldError::Undeclared`] for an unknown name,
    /// [`FieldError::WrongOwner`] for a declaration on another type or activity,
    /// or [`FieldError::OtherLog`] for a field from an independent log.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{DataType, OCEL, Timestamp, Value};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object_field("order", "status", DataType::String)
    ///     .object("o1", "order")
    ///     .object_value("o1", "status", t(20), Value::String("paid"))
    ///     .build()?;
    /// let o1 = ocel.object("o1").unwrap();
    ///
    /// assert_eq!(o1.value_at("status", t(19))?, None);
    /// assert_eq!(o1.value_at("status", t(20))?, Some(Value::String("paid")));
    /// assert!(o1.value_at("state", t(20)).is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[inline]
    pub fn value_at(
        self,
        field: impl FieldKey,
        time: Timestamp,
    ) -> Result<Option<Value<'a>>, FieldError> {
        let log = &self.ocel.log;
        let field = resolve(field, self.ocel, log.otype(self.key))?;
        Ok(log.value_at(self.key, field, time))
    }

    /// Iterates over fields with a value at `time` in declaration order.
    ///
    /// Each pair contains a declaration and the value [`Self::value_at`] would
    /// return. Unset fields are skipped. The iterator reads values on demand.
    ///
    /// # Examples
    ///
    /// Two assignments share a timestamp. The state contains only the last
    /// one, while [`Self::history`] keeps both.
    ///
    /// ```
    /// use oceldb::{DataType, OCEL, Timestamp, Value};
    ///
    /// let t = Timestamp::from_unix_micros(20);
    /// let ocel = OCEL::builder()
    ///     .object_field("order", "status", DataType::String)
    ///     .object_field("order", "note", DataType::String)
    ///     .object("o1", "order")
    ///     .object_value("o1", "status", t, Value::String("paid"))
    ///     .object_value("o1", "status", t, Value::String("shipped"))
    ///     .build()?;
    ///
    /// let order = ocel.object("o1").expect("order added above");
    /// let state: Vec<_> = order.values_at(t)
    ///     .map(|(field, value)| (field.name(), value))
    ///     .collect();
    /// assert_eq!(state, [("status", Value::String("shipped"))]);
    /// assert_eq!(order.history("status")?.len(), 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[inline]
    pub fn values_at(self, time: Timestamp) -> Values<'a> {
        Values::of_object(self.ocel, self.key, time)
    }

    /// Returns all assignments to one field, ordered by effective time.
    ///
    /// Initial assignments come first. Assignments with the same effective
    /// time retain insertion order, including repeated values. A declared
    /// field without assignments yields an empty [`History`].
    ///
    /// # Errors
    ///
    /// Returns the same [`FieldError`] variants as [`Self::value_at`] when the
    /// name or declaration does not belong to this object.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object_field("order", "status", DataType::String)
    ///     .object("o1", "order")
    ///     .object_value("o1", "status", t(20), Value::String("paid"))
    ///     .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
    ///     .build()?;
    ///
    /// let history: Vec<_> = ocel.object("o1").unwrap().history("status")?.collect();
    /// assert_eq!(history, [
    ///     (EffectiveTime::Initial, Value::String("open")),
    ///     (EffectiveTime::At(t(20)), Value::String("paid")),
    /// ]);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[inline]
    pub fn history(self, field: impl FieldKey) -> Result<History<'a>, FieldError> {
        let log = &self.ocel.log;
        let field = resolve(field, self.ocel, log.otype(self.key))?;
        let assignments = log.history(self.key, field).iter();
        Ok(History { log, assignments })
    }
}

/// An iterator over objects in type order, then insertion order within each type.
///
/// Returned by [`OCEL::objects`] and [`OType::objects`]. Both `len()` and
/// `nth(n)` take constant time. The latter counts from the current cursor.
///
/// The remaining objects print as a table like [`Events`](crate::Events),
/// with the last value of every attribute.
#[derive(Clone)]
pub struct Objects<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) keys: Fibre<'a, O>,
}

impl<'a> Iterator for Objects<'a> {
    type Item = Object<'a>;

    #[inline]
    fn next(&mut self) -> Option<Object<'a>> {
        let key = self.keys.next()?;
        Some(Object {
            ocel: self.ocel,
            key,
        })
    }

    /// Skips `n` objects without reading them, in constant time.
    #[inline]
    fn nth(&mut self, n: usize) -> Option<Object<'a>> {
        let key = self.keys.nth(n)?;
        Some(Object {
            ocel: self.ocel,
            key,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.keys.size_hint()
    }
}

impl ExactSizeIterator for Objects<'_> {}
