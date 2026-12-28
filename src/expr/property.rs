//! What a filter can read of a single record.
//!
//! These are the record that a filter tests, the ones that belong to it, and one
//! that `bind` kept. A set of records has no properties, so [`Steps`] whose origin
//! is not [`Single`] do not have these methods.

use super::binding::Binding;
use super::field::Selector;
use super::language::{End, Operand, Owner, Place, Property, Step};
use super::origin::{Single, Tested};
use super::{EventVar, LinkVar, ObjectVar, PairVar, RelationVar, Scalar, Steps, Traces, Values};
use crate::Timestamp;

/// A record with an external ID: an event or an object.
pub trait Identified {}
impl Identified for EventVar {}
impl Identified for ObjectVar {}

/// A record with a qualifier: a link or a relation.
pub trait Qualified {}
impl Qualified for LinkVar {}
impl Qualified for RelationVar {}

impl<O: Single, S> Steps<O, S> {
    fn owner(&self) -> Owner {
        Owner::Tested(self.origin.next(), self.path.clone())
    }
}

impl<S> Binding<'_, S> {
    fn owner(&self) -> Owner {
        Owner::Bound(self.name.to_owned(), self.kind)
    }
}

// Written once for a single record in a filter and for a record kept by `bind`.
macro_rules! properties {
    ([$($origins:tt)*] $record:ident<$origin:tt>) => {
        impl<$($origins)* S: Identified> $record<$origin, S> {
            /// Returns the external ID, unique among events or among objects.
            pub fn id(&self) -> Scalar<String> {
                Scalar::new(Operand::Property(self.owner(), Property::Id))
            }
        }

        impl<$($origins)* S: Qualified> $record<$origin, S> {
            /// Returns the qualifier, which can be missing.
            ///
            /// A missing qualifier differs from an empty text. Use
            /// [`is_null`](Scalar::is_null) to find it.
            pub fn qualifier(&self) -> Scalar<Option<String>> {
                Scalar::new(Operand::Property(self.owner(), Property::Qualifier))
            }
        }

        impl<$($origins)*> $record<$origin, EventVar> {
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
            /// use oceldb::expr::field;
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

        impl<$($origins)*> $record<$origin, ObjectVar> {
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

properties!([O: Single,] Steps<O>);
properties!([] Binding<'_>);

// What belongs to a tested link, relation or pair is a single record again, so
// its properties can be read as well. An object has a single trace.

impl<S> Steps<Tested, S> {
    fn one<T>(&self, step: Step) -> Steps<Tested, T> {
        Steps::new(self.origin.clone(), self.path.then(step))
    }
}

impl Steps<Tested, LinkVar> {
    /// Returns the event of the link.
    pub fn event(&self) -> Steps<Tested, EventVar> {
        self.one(Step::Image(End::Event))
    }

    /// Returns the object of the link.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .event("e1", "pack", Timestamp::from_unix_micros(10))
    ///     .link("e1", "o1", None)
    ///     .link("e1", "i1", None)
    ///     .build()?;
    ///
    /// let links = Query::new(&ocel).events().links();
    /// let items = links.filter(|l| l.object().otype().eq("item"));
    /// assert_eq!(items.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn object(&self) -> Steps<Tested, ObjectVar> {
        self.one(Step::Image(End::Object))
    }
}

impl Steps<Tested, ObjectVar> {
    /// Returns the trace of the object.
    ///
    /// See [`Traces`] for the steps that start there. A set of objects has
    /// [`traces`](Steps::traces) instead, so this does not compile:
    ///
    /// ```compile_fail,E0599
    /// use oceldb::{OCEL, Query};
    ///
    /// # let ocel = OCEL::builder().build()?;
    /// Query::new(&ocel).objects().trace().last().collect()?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn trace(&self) -> Traces<Tested> {
        Traces::new(self.clone())
    }
}

impl Steps<Tested, RelationVar> {
    /// Returns the source of the relation.
    pub fn source(&self) -> Steps<Tested, ObjectVar> {
        self.one(Step::Image(End::Source))
    }

    /// Returns the target of the relation.
    pub fn target(&self) -> Steps<Tested, ObjectVar> {
        self.one(Step::Image(End::Target))
    }
}

impl Steps<Tested, PairVar> {
    /// Returns the object whose trace contains the pair.
    pub fn object(&self) -> Steps<Tested, ObjectVar> {
        self.one(Step::At(Place::Object))
    }

    /// Returns the first event of the pair.
    pub fn source(&self) -> Steps<Tested, EventVar> {
        self.one(Step::At(Place::Source))
    }

    /// Returns the second event of the pair.
    pub fn target(&self) -> Steps<Tested, EventVar> {
        self.one(Step::At(Place::Target))
    }
}
