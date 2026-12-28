//! Short forms. Each method is written once in terms of the base methods
//! and works for whole queries and for paths inside a filter.
//!
//! To add a filter, write a method that calls `filter`. To add a step,
//! write a method that chains existing ones.

use std::ops::{Bound, RangeBounds};

use super::binding::Binding;
use super::language::{Connective, Test, Turn};
use super::origin::{Counted, Origin, Tested};
use super::property::{Identified, Qualified};
use super::{Condition, EventVar, ObjectVar, Scalar, Steps, Traces};
use crate::{Direction, Timestamp};

impl<O: Origin, S> Steps<O, S> {
    /// Keeps the records from which the path leads to at least one record.
    ///
    /// Short for `filter(|v| path(v).exists())`.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("o2", "order")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
    ///     .link("e1", "o1", None)
    ///     .build()?;
    ///
    /// let orders = Query::new(&ocel).objects().with_otype("order");
    /// let paid = orders.with(|o| o.events().with_activity("pay"));
    /// let open = orders.without(|o| o.events().with_activity("pay"));
    /// assert_eq!(paid.collect()?.num_rows(), 1);
    /// assert_eq!(open.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn with<P: Counted, T>(
        &self,
        path: impl FnOnce(&Steps<Tested, S>) -> Steps<P, T>,
    ) -> Steps<O::Next, S> {
        self.filter(|v| path(v).exists())
    }

    /// Keeps the records from which the path leads nowhere.
    ///
    /// Short for `filter(|v| path(v).exactly(0))`. See [`Self::with`].
    pub fn without<P: Counted, T>(
        &self,
        path: impl FnOnce(&Steps<Tested, S>) -> Steps<P, T>,
    ) -> Steps<O::Next, S> {
        self.filter(|v| path(v).exactly(0))
    }
}

impl<O: Origin, S: Identified> Steps<O, S> {
    /// Keeps the record with this external ID.
    ///
    /// An unknown ID matches nothing.
    pub fn with_id(&self, id: impl Into<String>) -> Steps<O::Next, S> {
        self.filter(|record| record.id().eq(id))
    }

    /// Keeps the records with any of these external IDs.
    ///
    /// Repeated and unknown IDs have no effect. An empty list matches nothing.
    pub fn with_ids(&self, ids: impl IntoIterator<Item = impl Into<String>>) -> Steps<O::Next, S> {
        self.filter(|record| record.id().is_in(ids))
    }

    /// Keeps only the record that [`bind`](Steps::bind) kept under this name.
    pub fn matching(&self, other: Binding<'_, S>) -> Steps<O::Next, S> {
        self.filter(|record| record.id().eq(other.id()))
    }

    /// Excludes the record that [`bind`](Steps::bind) kept under this name.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::expr::binding;
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("o2", "order")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
    ///     .link("e1", "o1", None)
    ///     .link("e1", "o2", None)
    ///     .build()?;
    ///
    /// // Pairs of different orders that share an event.
    /// let order = binding::object("order");
    /// let start = Query::new(&ocel).objects().bind(order);
    /// let pairs = start.events().objects().excluding(order);
    /// assert_eq!(pairs.collect()?.num_rows(), 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn excluding(&self, other: Binding<'_, S>) -> Steps<O::Next, S> {
        self.filter(|record| !record.id().eq(other.id()))
    }
}

impl<O: Origin, S: Qualified> Steps<O, S> {
    /// Keeps the links or relations with this qualifier.
    ///
    /// An empty text only matches an empty qualifier. For a missing one use
    /// [`Self::without_qualifier`].
    pub fn with_qualifier(&self, qualifier: impl Into<String>) -> Steps<O::Next, S> {
        self.filter(|edge| edge.qualifier().eq(qualifier))
    }

    /// Keeps the links or relations with any of these qualifiers.
    ///
    /// A missing qualifier never matches.
    pub fn with_qualifiers(
        &self,
        qualifiers: impl IntoIterator<Item = impl Into<String>>,
    ) -> Steps<O::Next, S> {
        self.filter(|edge| edge.qualifier().is_in(qualifiers))
    }

    /// Keeps the links or relations without a qualifier.
    pub fn without_qualifier(&self) -> Steps<O::Next, S> {
        self.filter(|edge| edge.qualifier().is_null())
    }
}

impl<O: Origin> Steps<O, EventVar> {
    /// Keeps the events of this activity.
    ///
    /// The log must declare the activity, even if no event has it.
    pub fn with_activity(&self, activity: impl Into<String>) -> Steps<O::Next, EventVar> {
        self.filter(|event| event.activity().eq(activity))
    }

    /// Keeps the events of any of these activities.
    ///
    /// The log must declare all of them. An empty list matches nothing.
    pub fn with_activities(
        &self,
        activities: impl IntoIterator<Item = impl Into<String>>,
    ) -> Steps<O::Next, EventVar> {
        self.filter(|event| event.activity().is_in(activities))
    }

    /// Keeps the events before this time.
    ///
    /// Events at exactly this time are excluded. Pass a [`Timestamp`] or the
    /// time of another event, such as `payment.time()`.
    pub fn before(&self, time: impl Into<Scalar<Timestamp>>) -> Steps<O::Next, EventVar> {
        self.filter(|event| event.time().lt(time.into()))
    }

    /// Keeps the events after this time.
    ///
    /// Events at exactly this time are excluded. Pass a [`Timestamp`] or the
    /// time of another event, which a [`Duration`](std::time::Duration) can move.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "ship", t(15))
    ///     .event("e3", "return", t(40))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o1", None)
    ///     .build()?;
    ///
    /// // Events that another event of the order follows within 10 microseconds.
    /// let soon = Query::new(&ocel).events().with(|e| {
    ///     let end = e.time() + Duration::from_micros(10);
    ///     e.objects().events().after(e.time()).before(end)
    /// });
    /// assert_eq!(soon.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn after(&self, time: impl Into<Scalar<Timestamp>>) -> Steps<O::Next, EventVar> {
        self.filter(|event| event.time().gt(time.into()))
    }

    /// Keeps the events in a range of time.
    ///
    /// `start..end` excludes the end and `start..=end` includes it. A range
    /// without a start or an end is open on that side. Both ends are a
    /// [`Timestamp`] or the time of another event, as in
    /// `payment.time()..payment.time() + day`.
    pub fn during<T>(&self, range: impl RangeBounds<T>) -> Steps<O::Next, EventVar>
    where
        T: Into<Scalar<Timestamp>> + Clone,
    {
        self.filter(|event| is_within(&event.time(), range))
    }
}

impl<O: Origin> Steps<O, ObjectVar> {
    /// Keeps the objects of this type.
    ///
    /// The log must declare the type, even if no object has it.
    pub fn with_otype(&self, otype: impl Into<String>) -> Steps<O::Next, ObjectVar> {
        self.filter(|object| object.otype().eq(otype))
    }

    /// Keeps the objects of any of these types.
    ///
    /// The log must declare all of them. An empty list matches nothing.
    pub fn with_otypes(
        &self,
        otypes: impl IntoIterator<Item = impl Into<String>>,
    ) -> Steps<O::Next, ObjectVar> {
        self.filter(|object| object.otype().is_in(otypes))
    }
}

impl<O: Origin> Steps<O, EventVar> {
    /// Leads to the objects linked to these events.
    ///
    /// Short for `links().objects()`.
    pub fn objects(&self) -> Steps<O::Next, ObjectVar> {
        self.links().objects()
    }

    /// Leads to the objects linked to these events with this qualifier.
    pub fn objects_via(&self, qualifier: impl Into<String>) -> Steps<O::Next, ObjectVar> {
        self.links().with_qualifier(qualifier).objects()
    }
}

impl<O: Origin> Steps<O, ObjectVar> {
    /// Leads to the events linked to these objects.
    ///
    /// Short for `links().events()`.
    pub fn events(&self) -> Steps<O::Next, EventVar> {
        self.links().events()
    }

    /// Leads to the events linked to these objects with this qualifier.
    pub fn events_via(&self, qualifier: impl Into<String>) -> Steps<O::Next, EventVar> {
        self.links().with_qualifier(qualifier).events()
    }

    /// Leads to the targets of the outgoing relations.
    ///
    /// Short for `relations(Direction::Outgoing).targets()`.
    pub fn targets(&self) -> Steps<O::Next, ObjectVar> {
        self.relations(Direction::Outgoing).targets()
    }

    /// Leads to the targets of the outgoing relations with this qualifier.
    pub fn targets_via(&self, qualifier: impl Into<String>) -> Steps<O::Next, ObjectVar> {
        let relations = self.relations(Direction::Outgoing);
        relations.with_qualifier(qualifier).targets()
    }

    /// Leads to the sources of the incoming relations.
    ///
    /// Short for `relations(Direction::Incoming).sources()`.
    pub fn sources(&self) -> Steps<O::Next, ObjectVar> {
        self.relations(Direction::Incoming).sources()
    }

    /// Leads to the sources of the incoming relations with this qualifier.
    pub fn sources_via(&self, qualifier: impl Into<String>) -> Steps<O::Next, ObjectVar> {
        let relations = self.relations(Direction::Incoming);
        relations.with_qualifier(qualifier).sources()
    }
}

/// Conditions on the order of the events in the
/// [trace](crate::Object::trace) of an object.
impl Steps<Tested, ObjectVar> {
    /// Requires an event of activity `source` with one of activity `target`
    /// directly after it.
    ///
    /// Asks whether [`trace().pairs()`](super::Traces::pairs) contains a pair of
    /// these activities. The log must declare both.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("o2", "order")
    ///     .event("e1", "confirm", t(10))
    ///     .event("e2", "pay", t(20))
    ///     .event("e3", "confirm", t(30))
    ///     .event("e4", "remind", t(40))
    ///     .event("e5", "pay", t(50))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o2", None)
    ///     .link("e4", "o2", None)
    ///     .link("e5", "o2", None)
    ///     .build()?;
    ///
    /// let orders = Query::new(&ocel).objects();
    /// let directly = orders.filter(|o| o.directly_follows("confirm", "pay"));
    /// let eventually = orders.filter(|o| o.eventually_follows("confirm", "pay"));
    /// assert_eq!(directly.collect()?.num_rows(), 1);
    /// assert_eq!(eventually.collect()?.num_rows(), 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn directly_follows(
        &self,
        source: impl Into<String>,
        target: impl Into<String>,
    ) -> Condition {
        self.follows(Turn::Next, source, target)
    }

    /// Requires an event of activity `source` with one of activity `target`
    /// anywhere after it.
    ///
    /// Events with the same time count in the order of
    /// [`OCEL::events`](crate::OCEL::events), so [`Self::directly_follows`]
    /// implies this condition. A comparison of their times would miss them.
    pub fn eventually_follows(
        &self,
        source: impl Into<String>,
        target: impl Into<String>,
    ) -> Condition {
        self.follows(Turn::Later, source, target)
    }

    fn follows(
        &self,
        turn: Turn,
        source: impl Into<String>,
        target: impl Into<String>,
    ) -> Condition {
        let sources = self.links().filter(|l| l.event().activity().eq(source));
        sources.turn(turn).events().with_activity(target).exists()
    }
}

impl<O: Origin> Traces<O> {
    /// Keeps the events of each trace before this time.
    ///
    /// Events at exactly this time are excluded. Pass a [`Timestamp`] or the
    /// time of another event. Like [`Self::after`] and [`Self::during`], this
    /// finds the place of the time without a look at every event.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "place", t(10))
    ///     .event("e2", "check", t(20))
    ///     .event("e3", "pay", t(30))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o1", None)
    ///     .build()?;
    ///
    /// // The last thing that had happened to each order at this time.
    /// let orders = Query::new(&ocel).objects().with_otype("order");
    /// let latest = orders.traces().before(t(25)).last();
    /// assert_eq!(latest.with_activity("check").collect()?.num_rows(), 1);
    ///
    /// // Payments of orders whose last event before was a check.
    /// let payments = Query::new(&ocel).events().with_activity("pay");
    /// let checked = payments.with(|e| {
    ///     let before = e.objects().traces().before(e.time()).last();
    ///     before.with_activity("check")
    /// });
    /// assert_eq!(checked.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn before(&self, time: impl Into<Scalar<Timestamp>>) -> Self {
        self.filter(|event| event.time().lt(time.into()))
    }

    /// Keeps the events of each trace after this time.
    ///
    /// Events at exactly this time are excluded. See [`Self::before`].
    pub fn after(&self, time: impl Into<Scalar<Timestamp>>) -> Self {
        self.filter(|event| event.time().gt(time.into()))
    }

    /// Keeps the events of each trace in a range of time.
    ///
    /// `start..end` excludes the end and `start..=end` includes it. A range
    /// without a start or an end is open on that side. See [`Self::before`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "check", t(20))
    ///     .event("e3", "ship", t(30))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o1", None)
    ///     .build()?;
    ///
    /// let orders = Query::new(&ocel).objects().with_otype("order");
    /// let pairs = orders.traces().during(t(10)..=t(30)).pairs();
    /// assert_eq!(pairs.collect()?.num_rows(), 2);
    ///
    /// // Payments with a check in the 15 microseconds from then on.
    /// let payments = Query::new(&ocel).events().with_activity("pay");
    /// let checked = payments.with(|e| {
    ///     let end = e.time() + Duration::from_micros(15);
    ///     let soon = e.objects().traces().during(e.time()..end);
    ///     soon.last().with_activity("check")
    /// });
    /// assert_eq!(checked.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn during<T>(&self, range: impl RangeBounds<T>) -> Self
    where
        T: Into<Scalar<Timestamp>> + Clone,
    {
        self.filter(|event| is_within(&event.time(), range))
    }
}

/// Requires that a time is in a range. An open side requires nothing.
fn is_within<T>(time: &Scalar<Timestamp>, range: impl RangeBounds<T>) -> Condition
where
    T: Into<Scalar<Timestamp>> + Clone,
{
    let start = match range.start_bound() {
        Bound::Included(start) => Some(time.ge(start.clone().into())),
        Bound::Excluded(start) => Some(time.gt(start.clone().into())),
        Bound::Unbounded => None,
    };
    let end = match range.end_bound() {
        Bound::Included(end) => Some(time.le(end.clone().into())),
        Bound::Excluded(end) => Some(time.lt(end.clone().into())),
        Bound::Unbounded => None,
    };
    let sides = start.into_iter().chain(end).map(|side| side.test);
    Condition::new(Test::Combine(Connective::And, sides.collect()))
}
