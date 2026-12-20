//! [`Event`] and the iterator [`Events`].

use crate::api::field::resolve;
use crate::store::{E, Key, Keys};
use crate::{Activity, FieldError, FieldKey, Links, OCEL, Timestamp, Value, Values};

/// A recorded occurrence of an [`Activity`] at a single [`Timestamp`].
///
/// Use [`Self::links`] to visit participating objects and [`Self::value`]
/// to read a field declared on the activity. Each field has at most one
/// value for this event.
///
/// Obtain a handle from [`OCEL::event`], [`OCEL::events`],
/// [`Activity::events`] or [`Link::event`](crate::Link::event).
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp, Value};
///
/// let ocel = OCEL::builder()
///     .event_field("pay", "amount", DataType::Float)
///     .object("o1", "order")
///     .event("e1", "pay", Timestamp::from_unix_micros(1_000))
///     .event_value("e1", "amount", Value::Float(9.5))
///     .link("e1", "o1", Some("order"))
///     .build()?;
///
/// let e1 = ocel.event("e1").unwrap();
/// assert_eq!(e1.time(), Timestamp::from_unix_micros(1_000));
/// assert_eq!(e1.activity().name(), "pay");
/// assert_eq!(e1.value("amount")?, Some(Value::Float(9.5)));
/// assert_eq!(e1.links().len(), 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy)]
pub struct Event<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) key: Key<E>,
}

impl<'a> Event<'a> {
    /// Returns the zero-based position of this event in [`OCEL::events`].
    ///
    /// Use `ocel.events().nth(index)` for constant-time access within this
    /// log or any clone. The index is global even when the handle came from
    /// [`Activity::events`]. Use [`Self::id`] for references across imports.
    #[inline]
    pub fn index(self) -> usize {
        self.key.pos() as usize
    }

    /// Returns the external ID, unique among events in this log.
    ///
    /// The string borrows the log. [`OCEL::event`] resolves it back to this event.
    #[inline]
    pub fn id(self) -> &'a str {
        self.ocel.store.event_id(self.key)
    }

    /// Returns the instant at which this event occurred.
    ///
    /// Pass this timestamp to [`Object::value_at`](crate::Object::value_at)
    /// to include changes effective at the event itself.
    #[inline]
    pub fn time(self) -> Timestamp {
        Timestamp::from_unix_micros(self.ocel.store.time(self.key))
    }

    /// Returns the [`Activity`] that declares this event's fields.
    ///
    /// [`Activity::events`] visits all events with the same declaration.
    #[inline]
    pub fn activity(self) -> Activity<'a> {
        Activity {
            ocel: self.ocel,
            key: self.ocel.store.activity_of(self.key),
        }
    }

    /// Returns this event's links in insertion order.
    ///
    /// Each link retains its qualifier and its own identity, even when both
    /// endpoints match another link. Project links to objects and deduplicate
    /// the resulting handles to count distinct participants.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    /// use std::collections::HashSet;
    ///
    /// let ocel = OCEL::builder()
    ///     .event("e1", "review", Timestamp::from_unix_micros(0))
    ///     .object("p1", "person")
    ///     .link("e1", "p1", Some("author"))
    ///     .link("e1", "p1", Some("reviewer"))
    ///     .build()?;
    ///
    /// let review = ocel.event("e1").expect("review added above");
    /// assert_eq!(review.links().len(), 2);
    /// let people: HashSet<_> = review.links().map(|link| link.object()).collect();
    /// assert_eq!(people.len(), 1);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn links(self) -> Links<'a> {
        Links {
            ocel: self.ocel,
            walk: self.ocel.store.links_of_event(self.key),
        }
    }

    /// Returns the event's value of a field, or `Ok(None)` if the event
    /// has no value for it.
    ///
    /// The field is given by name or as a [`Field`](crate::Field). Passing a
    /// `Field` skips the lookup by name, which pays off when reading one
    /// field of many events.
    ///
    /// # Errors
    ///
    /// Returns a [`FieldError`] if the field is not declared on the
    /// event's activity, or belongs to another log.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{DataType, FieldError, OCEL, Timestamp, Value};
    ///
    /// let ocel = OCEL::builder()
    ///     .event_field("pay", "amount", DataType::Float)
    ///     .event_field("pay", "note", DataType::String)
    ///     .event("e1", "pay", Timestamp::from_unix_micros(0))
    ///     .event_value("e1", "amount", Value::Float(9.5))
    ///     .build()?;
    /// let e1 = ocel.event("e1").unwrap();
    ///
    /// assert_eq!(e1.value("amount")?, Some(Value::Float(9.5)));
    /// assert_eq!(e1.value("note")?, None);
    /// assert!(matches!(e1.value("amuont"), Err(FieldError::Undeclared(_))));
    ///
    /// // Look the field up once to read it on many events.
    /// let amount = e1.activity().field("amount").unwrap();
    /// let mut total = 0.0;
    /// for payment in e1.activity().events() {
    ///     if let Some(Value::Float(value)) = payment.value(amount)? {
    ///         total += value;
    ///     }
    /// }
    /// assert_eq!(total, 9.5);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[inline]
    pub fn value(self, field: impl FieldKey) -> Result<Option<Value<'a>>, FieldError> {
        let store = &self.ocel.store;
        let field = resolve(field, self.ocel, store.activity_of(self.key))?;
        Ok(store.event_value(field, store.event_rank(self.key)))
    }

    /// Iterates over assigned fields and their values in declaration order.
    ///
    /// Use [`Self::value`] to distinguish an unset field from an unknown name.
    /// See [`Values`] for an example of collecting the assigned values.
    #[inline]
    pub fn values(self) -> Values<'a> {
        let store = &self.ocel.store;
        Values::of_event(
            self.ocel,
            store.activity_of(self.key),
            store.event_rank(self.key),
        )
    }
}

/// An iterator over events in chronological order, with ties in insertion order.
///
/// Returned by [`OCEL::events`] and [`Activity::events`]. Both `len()` and
/// `nth(n)` take constant time. The latter counts from the current cursor.
///
/// # Display
///
/// The remaining events print as a table with their objects as
/// `(id, type): qualifier` and their attributes as `(name, type): value`.
/// Only the first and last five rows are read and shown. A `…` marks what
/// does not fit into 140 characters. Set another width in the format string.
///
/// ```
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "pay", Timestamp::from_unix_micros(0))
///     .link("e1", "o1", Some("target"))
///     .build()?;
///
/// let wide = ocel.events().to_string();
/// assert!(wide.contains("(o1, order): target"));
/// let narrow = format!("{:60}", ocel.events());
/// assert!(narrow.lines().all(|line| line.chars().count() <= 60));
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone)]
pub struct Events<'a> {
    pub(crate) ocel: &'a OCEL,
    pub(crate) keys: Keys<'a, E>,
}

impl<'a> Iterator for Events<'a> {
    type Item = Event<'a>;

    #[inline]
    fn next(&mut self) -> Option<Event<'a>> {
        let key = self.keys.next()?;
        Some(Event {
            ocel: self.ocel,
            key,
        })
    }

    /// Skips `n` events without reading them, in constant time.
    #[inline]
    fn nth(&mut self, n: usize) -> Option<Event<'a>> {
        let key = self.keys.nth(n)?;
        Some(Event {
            ocel: self.ocel,
            key,
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.keys.size_hint()
    }
}

impl ExactSizeIterator for Events<'_> {}
