//! Names for the records that [`bind`](super::Steps::bind) keeps.
//!
//! A text such as `"payment"` is enough to add the columns of a record to
//! the result. To read its properties in later filters as well, create the
//! name first.
//!
//! ```
//! use oceldb::query::binding;
//! use oceldb::{OCEL, Query, Timestamp};
//!
//! let t = Timestamp::from_unix_micros;
//! let ocel = OCEL::builder()
//!     .object("o1", "order")
//!     .event("e1", "pay", t(10))
//!     .event("e2", "ship", t(20))
//!     .link("e1", "o1", None)
//!     .link("e2", "o1", None)
//!     .build()?;
//!
//! let payment = binding::event("payment");
//! let later = Query::new(&ocel)
//!     .events()
//!     .with_activity("pay")
//!     .bind(payment)
//!     .objects()
//!     .events()
//!     .filter(|e| e.time().gt(payment.time()));
//! assert_eq!(later.collect()?.num_rows(), 1);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::marker::PhantomData;

use super::field::OutputSelector;
use super::{EventVar, LinkVar, ObjectVar, RelationVar, Scalar};
use crate::Timestamp;
use crate::query::path::{Bound, Included, Kind, Operand};

/// The name of a kept record of kind `S`.
///
/// Obtain one from [`event`], [`object`], [`link`] or [`relation`] and pass it
/// to [`bind`](super::Steps::bind). Later filters can then read the same
/// properties as of the record they test. It is [`Copy`], so it can be used
/// again after `bind`.
#[derive(Clone, Copy, Debug)]
pub struct Binding<'n, S> {
    pub(crate) name: &'n str,
    pub(crate) kind: Kind,
    sort: PhantomData<fn() -> S>,
}

impl<'n, S> Binding<'n, S> {
    fn new(name: &'n str, kind: Kind) -> Self {
        let sort = PhantomData;
        Self { name, kind, sort }
    }
}

/// Names an event.
pub fn event(name: &str) -> Binding<'_, EventVar> {
    Binding::new(name, Kind::Event)
}

/// Names an object.
pub fn object(name: &str) -> Binding<'_, ObjectVar> {
    Binding::new(name, Kind::Object)
}

/// Names a link.
pub fn link(name: &str) -> Binding<'_, LinkVar> {
    Binding::new(name, Kind::Link)
}

/// Names a relation.
pub fn relation(name: &str) -> Binding<'_, RelationVar> {
    Binding::new(name, Kind::Relation)
}

/// What [`bind`](super::Steps::bind) adds to the result: a name, and
/// attributes as further columns.
///
/// A text or a [`Binding`] converts into one. Obtain one with attributes from
/// [`Binding::include`] or [`Binding::include_at`].
#[derive(Clone, Debug)]
#[must_use = "pass it to bind() to include its columns"]
pub struct BindingSpec<S> {
    pub(crate) bound: Bound,
    sort: PhantomData<fn() -> S>,
}

impl<S> BindingSpec<S> {
    fn and(mut self, field: OutputSelector, time: Option<Operand>) -> Self {
        let field = field.field;
        self.bound.included.push(Included { field, time });
        self
    }
}

impl<S, T: Into<String>> From<T> for BindingSpec<S> {
    fn from(name: T) -> Self {
        let bound = Bound {
            name: name.into(),
            included: Vec::new(),
        };
        let sort = PhantomData;
        Self { bound, sort }
    }
}

impl<S> From<Binding<'_, S>> for BindingSpec<S> {
    fn from(binding: Binding<'_, S>) -> Self {
        binding.name.into()
    }
}

impl BindingSpec<EventVar> {
    /// Adds an attribute of the event as a column.
    ///
    /// The column follows those of the record in the order of the calls. Its
    /// name is that of the record, a dot and that of the attribute. It is null
    /// where the value is missing or the activity does not declare the
    /// attribute.
    pub fn include(self, field: impl Into<OutputSelector>) -> Self {
        self.and(field.into(), None)
    }
}

impl BindingSpec<ObjectVar> {
    /// Adds an attribute of the object at a point in time as a column.
    ///
    /// The value is the one that [`value_at`](super::Steps::value_at) reads. The
    /// time can be that of an event kept earlier. The column is named and
    /// ordered as for [`BindingSpec::include`].
    pub fn include_at(
        self,
        field: impl Into<OutputSelector>,
        time: impl Into<Scalar<Timestamp>>,
    ) -> Self {
        self.and(field.into(), Some(time.into().operand))
    }
}

impl Binding<'_, EventVar> {
    /// Adds an attribute of the event as a column. See
    /// [`BindingSpec::include`].
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::query::binding;
    /// use oceldb::{DataType, OCEL, Query, Timestamp, Value};
    ///
    /// let ocel = OCEL::builder()
    ///     .event_field("pay", "amount", DataType::Float)
    ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
    ///     .event_value("e1", "amount", Value::Float(120.0))
    ///     .build()?;
    ///
    /// let payment = binding::event("payment");
    /// let batch = Query::new(&ocel)
    ///     .events()
    ///     .bind(payment.include("amount"))
    ///     .collect()?;
    /// assert!(batch.column_by_name("payment.amount").is_some());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn include(self, field: impl Into<OutputSelector>) -> BindingSpec<EventVar> {
        BindingSpec::from(self).include(field)
    }
}

impl Binding<'_, ObjectVar> {
    /// Adds an attribute of the object at a point in time as a column. See
    /// [`BindingSpec::include_at`].
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::query::binding;
    /// use oceldb::{DataType, OCEL, Query, Timestamp, Value};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object_field("order", "status", DataType::String)
    ///     .object("o1", "order")
    ///     .object_value("o1", "status", t(10), Value::String("paid"))
    ///     .event("e1", "pay", t(10))
    ///     .link("e1", "o1", None)
    ///     .build()?;
    ///
    /// // The status of each order at the time of its payment.
    /// let (payment, order) = (binding::event("payment"), binding::object("order"));
    /// let batch = Query::new(&ocel)
    ///     .events()
    ///     .bind(payment)
    ///     .objects()
    ///     .bind(order.include_at("status", payment.time()))
    ///     .collect()?;
    /// assert_eq!(batch.column_by_name("order.status").unwrap().null_count(), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn include_at(
        self,
        field: impl Into<OutputSelector>,
        time: impl Into<Scalar<Timestamp>>,
    ) -> BindingSpec<ObjectVar> {
        BindingSpec::from(self).include_at(field, time)
    }
}
