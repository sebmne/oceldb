//! The base methods that lead from one set of records to another.

use std::marker::PhantomData;
use std::sync::Arc;

use super::Condition;
use super::language::{End, Kind, Path, Place, Repeat, Scope, Step, Trace, Turn};
use super::origin::{Origin, Set, Tested};
use crate::Direction;

/// Marks steps that lead to events.
///
/// An [`Event`](crate::Event) is a single record of a log. `EventVar` stands
/// for the events that a path leads to.
#[derive(Clone, Copy, Debug)]
pub enum EventVar {}

/// Marks steps that lead to objects. See [`Object`](crate::Object) for a
/// single record.
#[derive(Clone, Copy, Debug)]
pub enum ObjectVar {}

/// Marks steps that lead to links between events and objects. See
/// [`Link`](crate::Link) for a single record.
#[derive(Clone, Copy, Debug)]
pub enum LinkVar {}

/// Marks steps that lead to directed relations between objects. See
/// [`Relation`](crate::Relation) for a single record.
#[derive(Clone, Copy, Debug)]
pub enum RelationVar {}

/// Marks steps that lead to pairs of events that follow each other directly in
/// the [trace](crate::Object::trace) of an object.
///
/// The first event is the source of a pair and the second one its target. A
/// log does not record pairs. They follow from its links and the order of its
/// events.
#[derive(Clone, Copy, Debug)]
pub enum PairVar {}

/// The records of kind `S` that a path reaches from its origin `O`.
///
/// Obtain one from [`Query::events`](crate::Query::events) or
/// [`Query::objects`](crate::Query::objects). A [`filter`](Self::filter)
/// passes another one to its closure, which starts at the tested record.
/// A rule of a [`Filter`](crate::Filter) starts at what is
/// [left](crate::filter::Left) of a log.
///
/// All of them have the same steps. Only a query can be
/// [collected](Self::collect) and [keep](Self::bind) earlier records. Only a
/// [`Tested`] record and [`AtMostOne`](super::AtMostOne) other have properties, and
/// only a path from there can become a [`Condition`].
///
/// A record occurs once, however many ways lead to it. Every method returns
/// new steps and leaves these unchanged, so several paths can continue from
/// the same place.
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
///     .link("e1", "i1", Some("packed"))
///     .link("e1", "i1", Some("weighed"))
///     .build()?;
///
/// let packed = Query::new(&ocel).events().with_activity("pack");
/// // Two links lead to the same item.
/// assert_eq!(packed.links().collect()?.num_rows(), 3);
/// assert_eq!(packed.objects().collect()?.num_rows(), 2);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
#[must_use = "steps only describe a path, nothing is read yet"]
pub struct Steps<O, S> {
    pub(crate) origin: O,
    pub(crate) path: Path,
    kind: PhantomData<fn() -> S>,
}

impl<O, S> Steps<O, S> {
    pub(crate) fn new(origin: O, path: Path) -> Self {
        Self {
            origin,
            path,
            kind: PhantomData,
        }
    }
}

impl<O: Origin, S> Steps<O, S> {
    /// Leads to a set of records of kind `T`.
    pub(crate) fn then<T>(&self, step: Step) -> Steps<O::Next, T> {
        Steps::new(self.origin.next(), self.path.then(step))
    }

    /// Keeps the records for which the condition is true.
    ///
    /// The closure runs once, while the path is built. It receives the tested
    /// record, whose properties it can compare and from which it can take
    /// further steps. A filter inside another one can also read the records of
    /// the filters around it, and those kept by [`Self::bind`].
    ///
    /// A comparison with a missing value is neither true nor false. See
    /// [`Condition`].
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", t(10))
    ///     .event("e2", "ship", t(20))
    ///     .event("e3", "ship", t(5))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o1", None)
    ///     .build()?;
    ///
    /// // Shipments of an order that was paid before.
    /// let shipments = Query::new(&ocel).events().filter(|ship| {
    ///     let paid = ship
    ///         .objects()
    ///         .events()
    ///         .filter(|pay| pay.activity().eq("pay").and(pay.time().lt(ship.time())));
    ///     ship.activity().eq("ship").and(paid.exists())
    /// });
    /// assert_eq!(shipments.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn filter(
        &self,
        condition: impl FnOnce(&Steps<Tested, S>) -> Condition,
    ) -> Steps<O::Next, S> {
        let scope = Scope::new();
        let tested = Steps::new(Tested(scope.clone()), Path::new(self.path.end()));
        self.then(Step::Keep(scope, Arc::new(condition(&tested).test)))
    }
}

impl<O: Origin> Steps<O, EventVar> {
    /// Leads to the links of these events, one for each recorded link.
    pub fn links(&self) -> Steps<O::Next, LinkVar> {
        self.then(Step::Preimage(End::Event))
    }
}

impl<O: Set> Steps<O, LinkVar> {
    /// Leads to the events of these links.
    pub fn events(&self) -> Steps<O, EventVar> {
        self.then(Step::Image(End::Event))
    }

    /// Leads to the objects of these links.
    pub fn objects(&self) -> Steps<O, ObjectVar> {
        self.then(Step::Image(End::Object))
    }

    /// Leads to the links of the same objects at other events.
    pub(super) fn turn(&self, turn: Turn) -> Self {
        self.then(Step::Turn(turn))
    }
}

impl<O: Set> Steps<O, RelationVar> {
    /// Leads to the sources of these relations.
    pub fn sources(&self) -> Steps<O, ObjectVar> {
        self.then(Step::Image(End::Source))
    }

    /// Leads to the targets of these relations.
    pub fn targets(&self) -> Steps<O, ObjectVar> {
        self.then(Step::Image(End::Target))
    }
}

impl<O: Origin> Steps<O, ObjectVar> {
    /// Leads to the links of these objects, one for each recorded link.
    pub fn links(&self) -> Steps<O::Next, LinkVar> {
        self.then(Step::Preimage(End::Object))
    }

    /// Leads to the relations of these objects in one direction.
    ///
    /// [`Direction::Outgoing`] finds the relations whose source is one of these
    /// objects, and [`Direction::Incoming`] those whose target is. Continue with
    /// [`targets`](Steps::targets) or [`sources`](Steps::sources) to reach the
    /// objects at the other end.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{Direction, OCEL, Query};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .relation("o1", "i1", Some("contains"))
    ///     .build()?;
    ///
    /// let items = Query::new(&ocel).objects().with_otype("item");
    /// let contents = items.relations(Direction::Incoming).with_qualifier("contains");
    /// assert_eq!(contents.collect()?.num_rows(), 1);
    /// assert_eq!(items.relations(Direction::Outgoing).collect()?.num_rows(), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn relations(&self, direction: Direction) -> Steps<O::Next, RelationVar> {
        self.then(Step::Preimage(match direction {
            Direction::Outgoing => End::Source,
            Direction::Incoming => End::Target,
        }))
    }

    /// Leads to the objects that 1 to `max_depth` repetitions of `step` reach.
    ///
    /// A step is any path from an object to objects, such as
    /// `|o| o.events_via("from").objects_via("to")`. The closure runs once, and
    /// its filters apply to every repetition. To cross an object without having
    /// it in the result, filter after `reachable` and not inside the step.
    ///
    /// A start is only part of the result if a cycle leads back to it, or if
    /// another start reaches it. A `max_depth` of zero reaches nothing and
    /// [`usize::MAX`] has no limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("s", "shipment")
    ///     .object("b", "box")
    ///     .object("i", "item")
    ///     .relation("s", "b", Some("contains"))
    ///     .relation("b", "i", Some("contains"))
    ///     .build()?;
    ///
    /// let shipments = Query::new(&ocel).objects().with_otype("shipment");
    /// let contents = shipments.reachable(2, |o| o.targets_via("contains"));
    /// assert_eq!(contents.collect()?.num_rows(), 2);
    /// assert_eq!(contents.with_otype("item").collect()?.num_rows(), 1);
    ///
    /// // The box is no item, so the search does not get past it.
    /// let items = shipments.reachable(2, |o| o.targets_via("contains").with_otype("item"));
    /// assert_eq!(items.collect()?.num_rows(), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn reachable(
        &self,
        max_depth: usize,
        step: impl FnOnce(&Steps<Tested, ObjectVar>) -> Steps<Scope, ObjectVar>,
    ) -> Steps<O::Next, ObjectVar> {
        let start = Scope::new();
        let object = Steps::new(Tested(start.clone()), Path::new(Kind::Object));
        let Steps { origin, path, .. } = step(&object);
        self.then(Step::Repeat(Arc::new(Repeat {
            start,
            origin,
            path,
            max_depth,
        })))
    }
}

/// The traces of objects, one for each object.
///
/// The trace of an object is the sequence of its events in the order of
/// [`OCEL::events`](crate::OCEL::events). Each event occurs once, however many
/// links it has to the object. Obtain them from [`Steps::traces`]. The
/// trace of a tested object is its [`Steps::trace`], and that of a handle is
/// [`Object::trace`](crate::Object::trace).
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
///     .object("o2", "order")
///     .event("e1", "place", t(10))
///     .event("e2", "place", t(20))
///     .event("e3", "pay", t(30))
///     .event("e4", "pay", t(90))
///     .link("e1", "o1", None)
///     .link("e2", "o2", None)
///     .link("e3", "o1", None)
///     .link("e4", "o2", None)
///     .build()?;
/// let orders = Query::new(&ocel).objects().with_otype("order");
///
/// // Orders that end with a payment.
/// let paid = orders.with(|o| o.trace().last().with_activity("pay"));
/// assert_eq!(paid.collect()?.num_rows(), 2);
///
/// // Orders that had to wait for more than 50 microseconds between two events.
/// let slow = orders.traces().pairs().filter(|pair| {
///     let end = pair.source().time() + Duration::from_micros(50);
///     pair.target().time().gt(end)
/// });
/// assert_eq!(slow.objects().collect()?.num_rows(), 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
#[must_use = "traces only describe a path, nothing is read yet"]
pub struct Traces<O> {
    objects: Steps<O, ObjectVar>,
    /// The events that are left of each trace.
    events: Trace,
}

impl<O: Set> Steps<O, ObjectVar> {
    /// Turns to the traces of these objects, one for each of them.
    ///
    /// See [`Traces`] for the steps that start there. A tested object has a
    /// single trace, which is its [`trace`](Steps::trace). So this does not
    /// compile:
    ///
    /// ```compile_fail,E0599
    /// use oceldb::{OCEL, Query};
    ///
    /// # let ocel = OCEL::builder().activity("pay").build()?;
    /// let objects = Query::new(&ocel).objects();
    /// objects.with(|o| o.traces().last().with_activity("pay")).collect()?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn traces(&self) -> Traces<O> {
        Traces::new(self.clone())
    }
}

impl<O: Origin> Traces<O> {
    pub(super) fn new(objects: Steps<O, ObjectVar>) -> Self {
        Self {
            objects,
            events: Trace::default(),
        }
    }

    /// Keeps the events of each trace for which the condition is true.
    ///
    /// All steps then only see the events that are left. [`Self::pairs`] leads
    /// to those that follow each other once the others are gone, and
    /// [`Self::nth`] counts without the others.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "arrive", t(10))
    ///     .event("e2", "remind", t(20))
    ///     .event("e3", "start", t(30))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .link("e3", "o1", None)
    ///     .build()?;
    /// let traces = Query::new(&ocel).objects().traces();
    ///
    /// // From each arrival to the start that comes next, whatever is between.
    /// let waits = traces
    ///     .filter(|e| e.activity().is_in(["arrive", "start"]))
    ///     .pairs()
    ///     .filter(|p| {
    ///         let arrives = p.source().activity().eq("arrive");
    ///         arrives.and(p.target().activity().eq("start"))
    ///     });
    /// assert_eq!(waits.collect()?.num_rows(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn filter(&self, condition: impl FnOnce(&Steps<Tested, EventVar>) -> Condition) -> Self {
        let scope = Scope::new();
        let event = Steps::new(Tested(scope.clone()), Path::new(Kind::Event));
        let mut left = self.clone();
        left.events
            .0
            .push((scope, Arc::new(condition(&event).test)));
        left
    }

    /// Leads to the first event of each trace.
    ///
    /// In the trace of a tested object, this is [`AtMostOne`](super::AtMostOne)
    /// event, whose properties a condition can compare. The same holds for
    /// [`Self::last`] and [`Self::nth`].
    pub fn first(&self) -> Steps<O::One, EventVar> {
        self.nth(0)
    }

    /// Leads to the last event of each trace.
    pub fn last(&self) -> Steps<O::One, EventVar> {
        self.event(Step::Last(self.events.clone()))
    }

    /// Leads to the event at this place of each trace.
    ///
    /// The first event is at place zero, as in
    /// [`Iterator::nth`]. A trace that is too short leads to no event.
    pub fn nth(&self, n: usize) -> Steps<O::One, EventVar> {
        self.event(Step::Nth(n, self.events.clone()))
    }

    fn event(&self, step: Step) -> Steps<O::One, EventVar> {
        let Steps { origin, path, .. } = &self.objects;
        Steps::new(origin.one(), path.then(step))
    }

    /// Leads to all pairs of events that follow each other directly in the
    /// trace.
    ///
    /// A trace of `n` events has `n - 1` pairs. The same two events are a pair
    /// for each object that goes from one to the other.
    pub fn pairs(&self) -> Steps<O::Next, PairVar> {
        self.objects.then(Step::Pairs(self.events.clone()))
    }
}

impl<O: Set> Steps<O, PairVar> {
    /// Leads to the object of each pair, whose trace contains it.
    ///
    /// The events of a pair can have further objects. To reach those, start at
    /// [`Self::sources`] or [`Self::targets`].
    pub fn objects(&self) -> Steps<O, ObjectVar> {
        self.then(Step::At(Place::Object))
    }

    /// Leads to the first event of each pair.
    pub fn sources(&self) -> Steps<O, EventVar> {
        self.then(Step::At(Place::Source))
    }

    /// Leads to the second event of each pair.
    pub fn targets(&self) -> Steps<O, EventVar> {
        self.then(Step::At(Place::Target))
    }
}
