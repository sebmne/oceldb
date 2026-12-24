//! Short forms. Each method is written once in terms of the base methods
//! and works for whole queries and for paths inside a filter.
//!
//! To add a filter, write a method that calls `filter`. To add a step,
//! write a method that chains existing ones.

use std::ops::{Bound, RangeBounds};

use super::binding::Binding;
use super::property::{Identified, Qualified};
use super::{EventVar, ObjectVar, Scalar, Scope, Steps};
use crate::{Direction, Timestamp};

impl<O: Clone, S> Steps<O, S> {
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
    pub fn with<T>(&self, path: impl FnOnce(&Steps<Scope, S>) -> Steps<Scope, T>) -> Self {
        self.filter(|v| path(v).exists())
    }

    /// Keeps the records from which the path leads nowhere.
    ///
    /// Short for `filter(|v| path(v).exactly(0))`. See [`Self::with`].
    pub fn without<T>(&self, path: impl FnOnce(&Steps<Scope, S>) -> Steps<Scope, T>) -> Self {
        self.filter(|v| path(v).exactly(0))
    }
}

impl<O: Clone, S: Identified> Steps<O, S> {
    /// Keeps the record with this external ID.
    ///
    /// An unknown ID matches nothing.
    pub fn with_id(&self, id: impl Into<String>) -> Self {
        self.filter(|record| record.id().eq(id))
    }

    /// Keeps the records with any of these external IDs.
    ///
    /// Repeated and unknown IDs have no effect. An empty list matches nothing.
    pub fn with_ids(&self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.filter(|record| record.id().is_in(ids))
    }

    /// Keeps only the record that [`bind`](Steps::bind) kept under this name.
    pub fn matching(&self, other: Binding<'_, S>) -> Self {
        self.filter(|record| record.id().eq(other.id()))
    }

    /// Excludes the record that [`bind`](Steps::bind) kept under this name.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::query::binding;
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
    pub fn excluding(&self, other: Binding<'_, S>) -> Self {
        self.filter(|record| !record.id().eq(other.id()))
    }
}

impl<O: Clone, S: Qualified> Steps<O, S> {
    /// Keeps the links or relations with this qualifier.
    ///
    /// An empty text only matches an empty qualifier. For a missing one use
    /// [`Self::without_qualifier`].
    pub fn with_qualifier(&self, qualifier: impl Into<String>) -> Self {
        self.filter(|edge| edge.qualifier().eq(qualifier))
    }

    /// Keeps the links or relations with any of these qualifiers.
    ///
    /// A missing qualifier never matches.
    pub fn with_qualifiers(&self, qualifiers: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.filter(|edge| edge.qualifier().is_in(qualifiers))
    }

    /// Keeps the links or relations without a qualifier.
    pub fn without_qualifier(&self) -> Self {
        self.filter(|edge| edge.qualifier().is_null())
    }
}

impl<O: Clone> Steps<O, EventVar> {
    /// Keeps the events of this activity.
    ///
    /// The log must declare the activity, even if no event has it.
    pub fn with_activity(&self, activity: impl Into<String>) -> Self {
        self.filter(|event| event.activity().eq(activity))
    }

    /// Keeps the events of any of these activities.
    ///
    /// The log must declare all of them. An empty list matches nothing.
    pub fn with_activities(&self, activities: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.filter(|event| event.activity().is_in(activities))
    }

    /// Keeps the events before this time.
    ///
    /// Events at exactly this time are excluded. Pass a [`Timestamp`] or the
    /// time of another event, such as `payment.time()`.
    pub fn before(&self, time: impl Into<Scalar<Timestamp>>) -> Self {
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
    pub fn after(&self, time: impl Into<Scalar<Timestamp>>) -> Self {
        self.filter(|event| event.time().gt(time.into()))
    }

    /// Keeps the events in a range of time.
    ///
    /// `start..end` excludes the end and `start..=end` includes it. A range
    /// without a start or an end is open on that side.
    pub fn during(&self, range: impl RangeBounds<Timestamp>) -> Self {
        let events = match range.start_bound() {
            Bound::Included(&t) => self.filter(|event| event.time().ge(t)),
            Bound::Excluded(&t) => self.after(t),
            Bound::Unbounded => self.clone(),
        };
        match range.end_bound() {
            Bound::Included(&t) => events.filter(|event| event.time().le(t)),
            Bound::Excluded(&t) => events.before(t),
            Bound::Unbounded => events,
        }
    }
}

impl<O: Clone> Steps<O, ObjectVar> {
    /// Keeps the objects of this type.
    ///
    /// The log must declare the type, even if no object has it.
    pub fn with_otype(&self, otype: impl Into<String>) -> Self {
        self.filter(|object| object.otype().eq(otype))
    }

    /// Keeps the objects of any of these types.
    ///
    /// The log must declare all of them. An empty list matches nothing.
    pub fn with_otypes(&self, otypes: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.filter(|object| object.otype().is_in(otypes))
    }
}

impl<O: Clone> Steps<O, EventVar> {
    /// Leads to the objects linked to these events.
    ///
    /// Short for `links().objects()`.
    pub fn objects(&self) -> Steps<O, ObjectVar> {
        self.links().objects()
    }

    /// Leads to the objects linked to these events with this qualifier.
    pub fn objects_via(&self, qualifier: impl Into<String>) -> Steps<O, ObjectVar> {
        self.links().with_qualifier(qualifier).objects()
    }
}

impl<O: Clone> Steps<O, ObjectVar> {
    /// Leads to the events linked to these objects.
    ///
    /// Short for `links().events()`.
    pub fn events(&self) -> Steps<O, EventVar> {
        self.links().events()
    }

    /// Leads to the events linked to these objects with this qualifier.
    pub fn events_via(&self, qualifier: impl Into<String>) -> Steps<O, EventVar> {
        self.links().with_qualifier(qualifier).events()
    }

    /// Leads to the targets of the outgoing relations.
    ///
    /// Short for `relations(Direction::Outgoing).targets()`.
    pub fn targets(&self) -> Steps<O, ObjectVar> {
        self.relations(Direction::Outgoing).targets()
    }

    /// Leads to the targets of the outgoing relations with this qualifier.
    pub fn targets_via(&self, qualifier: impl Into<String>) -> Steps<O, ObjectVar> {
        let relations = self.relations(Direction::Outgoing);
        relations.with_qualifier(qualifier).targets()
    }

    /// Leads to the sources of the incoming relations.
    ///
    /// Short for `relations(Direction::Incoming).sources()`.
    pub fn sources(&self) -> Steps<O, ObjectVar> {
        self.relations(Direction::Incoming).sources()
    }

    /// Leads to the sources of the incoming relations with this qualifier.
    pub fn sources_via(&self, qualifier: impl Into<String>) -> Steps<O, ObjectVar> {
        let relations = self.relations(Direction::Incoming);
        relations.with_qualifier(qualifier).sources()
    }
}
