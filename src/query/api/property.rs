//! The properties of a record that a filter can read.

use super::binding::Binding;
use super::field::Selector;
use super::{EventVar, LinkVar, ObjectVar, RelationVar, Scalar, Scope, Steps, Values};
use crate::Timestamp;
use crate::query::path::{Operand, Owner, Property};

/// A record with an external ID: an event or an object.
pub trait Identified {}
impl Identified for EventVar {}
impl Identified for ObjectVar {}

/// A record with a qualifier: a link or a relation.
pub trait Qualified {}
impl Qualified for LinkVar {}
impl Qualified for RelationVar {}

impl<S> Steps<Scope, S> {
    fn owner(&self) -> Owner {
        match self.is_start() {
            true => Owner::Tested(self.origin.clone()),
            false => Owner::Reached,
        }
    }
}

impl<S> Binding<'_, S> {
    fn owner(&self) -> Owner {
        Owner::Bound(self.name.to_owned(), self.kind)
    }
}

// Written once for the record a filter tests and for a record kept by `bind`.
macro_rules! properties {
    ($record:ident<$origin:tt>) => {
        impl<S: Identified> $record<$origin, S> {
            /// Returns the external ID, unique among events or among objects.
            pub fn id(&self) -> Scalar<String> {
                Scalar::new(Operand::Property(self.owner(), Property::Id))
            }
        }

        impl<S: Qualified> $record<$origin, S> {
            /// Returns the qualifier, which can be missing.
            ///
            /// A missing qualifier differs from an empty text. Use
            /// [`is_null`](Scalar::is_null) to find it.
            pub fn qualifier(&self) -> Scalar<Option<String>> {
                Scalar::new(Operand::Property(self.owner(), Property::Qualifier))
            }
        }

        impl $record<$origin, EventVar> {
            /// Returns the name of the event's activity.
            pub fn activity(&self) -> Scalar<String> {
                Scalar::new(Operand::Property(self.owner(), Property::Activity))
            }

            /// Returns the time of the event.
            ///
            /// Add or subtract a [`Duration`](std::time::Duration) to move it.
            pub fn time(&self) -> Scalar<Timestamp> {
                Scalar::new(Operand::Property(self.owner(), Property::Time))
            }

            /// Returns an attribute of the event, which can be missing.
            ///
            /// The comparison determines the type `T`. If activities declare the name
            /// with different types, choose one with a [selector](super::field). For an
            /// event whose activity does not declare the attribute, every comparison is
            /// neither true nor false.
            ///
            /// # Examples
            ///
            /// ```
            /// use oceldb::query::field;
            /// use oceldb::{DataType, OCEL, Query, Timestamp, Value};
            ///
            /// let ocel = OCEL::builder()
            ///     .event_field("pay", "amount", DataType::Float)
            ///     .event_field("pay", "currency", DataType::String)
            ///     .event_field("count", "amount", DataType::Integer)
            ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
            ///     .event_value("e1", "amount", Value::Float(120.0))
            ///     .event_value("e1", "currency", Value::String("EUR"))
            ///     .build()?;
            ///
            /// let events = Query::new(&ocel).events();
            /// let euros = events.filter(|e| e.value("currency").eq("EUR"));
            /// assert_eq!(euros.collect()?.num_rows(), 1);
            /// let large = events.filter(|e| e.value(field::float("amount")).gt(100.0));
            /// assert_eq!(large.collect()?.num_rows(), 1);
            /// # Ok::<(), Box<dyn std::error::Error>>(())
            /// ```
            pub fn value<T>(&self, field: impl Into<Selector<T>>) -> Scalar<Option<T>> {
                Scalar::new(Operand::Value(self.owner(), field.into().field))
            }
        }

        impl $record<$origin, ObjectVar> {
            /// Returns the name of the object's type.
            pub fn otype(&self) -> Scalar<String> {
                Scalar::new(Operand::Property(self.owner(), Property::OType))
            }

            /// Returns all values that an attribute ever had, whatever the time.
            ///
            /// Test them with [`any`](Values::any) or [`all`](Values::all). Use
            /// [`Self::value_at`] for the value at one point in time.
            pub fn values<T>(&self, field: impl Into<Selector<T>>) -> Values<T> {
                Values::new(self.owner(), field.into().field)
            }

            /// Returns an attribute of the object at a point in time.
            ///
            /// This is the last value effective at or before `time`, as in
            /// [`Object::value_at`](crate::Object::value_at). It is missing before the
            /// first assignment. Pass a [`Timestamp`] or the time of an event. For an
            /// object whose type does not declare the attribute, every comparison is
            /// neither true nor false.
            ///
            /// # Examples
            ///
            /// ```
            /// use oceldb::{DataType, EffectiveTime, OCEL, Query, Timestamp, Value};
            ///
            /// let t = Timestamp::from_unix_micros;
            /// let ocel = OCEL::builder()
            ///     .object_field("order", "status", DataType::String)
            ///     .object("o1", "order")
            ///     .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
            ///     .object_value("o1", "status", t(20), Value::String("paid"))
            ///     .event("e1", "ship", t(10))
            ///     .event("e2", "ship", t(30))
            ///     .link("e1", "o1", None)
            ///     .link("e2", "o1", None)
            ///     .build()?;
            ///
            /// // Shipments of an order that was still open.
            /// let early = Query::new(&ocel).events().with(|e| {
            ///     e.objects().filter(|o| o.value_at("status", e.time()).eq("open"))
            /// });
            /// assert_eq!(early.collect()?.num_rows(), 1);
            /// # Ok::<(), Box<dyn std::error::Error>>(())
            /// ```
            pub fn value_at<T>(
                &self,
                field: impl Into<Selector<T>>,
                time: impl Into<Scalar<Timestamp>>,
            ) -> Scalar<Option<T>> {
                let time = Box::new(time.into().operand);
                Scalar::new(Operand::ValueAt(self.owner(), field.into().field, time))
            }
        }
    };
}

properties!(Steps<Scope>);
properties!(Binding<'_>);
