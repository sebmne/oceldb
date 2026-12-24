//! The base methods. All other methods of a query only combine these.

use std::marker::PhantomData;
use std::sync::Arc;

use super::Condition;
use super::binding::BindingSpec;
use crate::query::path::{End, Kind, Path, Repeat, Scope, Step, Test};
use crate::query::{QueryError, RecordBatch, collect};
use crate::{Direction, OCEL};

/// Marks steps that lead to events.
///
/// An [`Event`](crate::Event) is a single record of a log. `EventVar` stands
/// for the events that a query looks for.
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

/// The origin of a query that starts at all events or all objects of a log.
///
/// A path inside a filter starts at a [`Scope`] instead.
#[derive(Clone, Copy, Debug)]
pub struct Log<'a> {
    pub(crate) ocel: &'a OCEL,
}

/// The records of kind `S` that a query reaches from its origin `O`.
///
/// Obtain one from [`Query::events`](crate::Query::events) or
/// [`Query::objects`](crate::Query::objects). A [`filter`](Self::filter)
/// passes another one to its closure, which starts at the tested record.
/// Both have the same steps. Only the first can be
/// [collected](Self::collect), and only the second can become a
/// [`Condition`].
///
/// A record occurs once, however many ways lead to it. Every method returns
/// new steps and leaves these unchanged, so several queries can continue from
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
#[must_use = "a query only runs when it is collected"]
pub struct Steps<O, S> {
    pub(crate) origin: O,
    path: Path,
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

    /// Whether no step has been taken yet.
    pub(crate) fn is_start(&self) -> bool {
        self.path.steps.is_empty()
    }
}

impl<O: Clone, S> Steps<O, S> {
    /// Leads to records of kind `T`.
    fn then<T>(&self, step: Step) -> Steps<O, T> {
        Steps::new(self.origin.clone(), self.path.then(step))
    }
}

impl<O: Clone, S> Steps<O, S> {
    /// Keeps the records for which the condition is true.
    ///
    /// The closure runs once, while the query is built. It receives the tested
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
    pub fn filter(&self, condition: impl FnOnce(&Steps<Scope, S>) -> Condition) -> Self {
        let scope = Scope::new();
        let tested = Steps::new(scope.clone(), Path::new(self.path.end()));
        self.then(Step::Keep(scope, Arc::new(condition(&tested).test)))
    }
}

impl<O: Clone> Steps<O, EventVar> {
    /// Leads to the links of these events, one for each recorded link.
    pub fn links(&self) -> Steps<O, LinkVar> {
        self.then(Step::Preimage(End::Event))
    }
}

impl<O: Clone> Steps<O, LinkVar> {
    /// Leads to the events of these links.
    pub fn events(&self) -> Steps<O, EventVar> {
        self.then(Step::Image(End::Event))
    }

    /// Leads to the objects of these links.
    pub fn objects(&self) -> Steps<O, ObjectVar> {
        self.then(Step::Image(End::Object))
    }
}

impl<O: Clone> Steps<O, RelationVar> {
    /// Leads to the sources of these relations.
    pub fn sources(&self) -> Steps<O, ObjectVar> {
        self.then(Step::Image(End::Source))
    }

    /// Leads to the targets of these relations.
    pub fn targets(&self) -> Steps<O, ObjectVar> {
        self.then(Step::Image(End::Target))
    }
}

impl<O: Clone> Steps<O, ObjectVar> {
    /// Leads to the links of these objects, one for each recorded link.
    pub fn links(&self) -> Steps<O, LinkVar> {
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
    pub fn relations(&self, direction: Direction) -> Steps<O, RelationVar> {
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
    /// A start is only part of the result if a cycle leads back to it. A
    /// `max_depth` of zero reaches nothing and [`usize::MAX`] has no limit.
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
        step: impl FnOnce(&Steps<Scope, ObjectVar>) -> Steps<Scope, ObjectVar>,
    ) -> Self {
        let start = Scope::new();
        let Steps { origin, path, .. } = step(&Steps::new(start.clone(), Path::new(Kind::Object)));
        self.then(Step::Repeat(Arc::new(Repeat {
            start,
            origin,
            path,
            max_depth,
        })))
    }
}

/// A path inside a filter becomes a condition by counting the distinct
/// records at its end.
impl<S> Steps<Scope, S> {
    /// Requires that the path leads to at least one record.
    ///
    /// [`with`](Self::with) and [`without`](Self::without) are shorter if this is
    /// the whole condition.
    pub fn exists(&self) -> Condition {
        self.at_least(1)
    }

    /// Requires that the path leads to at least `n` distinct records.
    ///
    /// Several ways to one record count once. To count links or relations, end
    /// the path at them.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(10))
    ///     .link("e1", "o1", Some("payer"))
    ///     .link("e1", "o1", Some("invoice"))
    ///     .build()?;
    ///
    /// let orders = Query::new(&ocel).objects();
    /// let by_links = orders.filter(|o| o.links().at_least(2));
    /// let by_events = orders.filter(|o| o.events().at_least(2));
    /// assert_eq!(by_links.collect()?.num_rows(), 1);
    /// assert_eq!(by_events.collect()?.num_rows(), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn at_least(&self, n: usize) -> Condition {
        self.count(n, usize::MAX)
    }

    /// Requires that the path leads to at most `n` distinct records.
    ///
    /// This includes a path that leads nowhere. See [`Self::at_least`] for what
    /// counts.
    pub fn at_most(&self, n: usize) -> Condition {
        self.count(0, n)
    }

    /// Requires that the path leads to exactly `n` distinct records.
    ///
    /// See [`Self::at_least`] for what counts.
    pub fn exactly(&self, n: usize) -> Condition {
        self.count(n, n)
    }

    fn count(&self, min: usize, max: usize) -> Condition {
        let (scope, path) = (self.origin.clone(), self.path.clone());
        Condition::new(Test::Count(scope, path, min, max))
    }
}

impl<S> Steps<Log<'_>, S> {
    /// Keeps the current record in the result and for later filters.
    ///
    /// Pass a name such as `"order"`, or a [`binding`](super::binding) to read
    /// its properties later. The following steps start at each kept record on its
    /// own, so the result has one row for every combination of kept records and
    /// the last record.
    ///
    /// A name must not be empty or contain a dot, and each name can be used once.
    /// [`Self::collect`] checks this.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::query::binding;
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("p1", "pay", t(10))
    ///     .event("p2", "pay", t(20))
    ///     .event("s1", "ship", t(30))
    ///     .link("p1", "o1", None)
    ///     .link("p2", "o1", None)
    ///     .link("s1", "o1", None)
    ///     .build()?;
    ///
    /// let payment = binding::event("payment");
    /// let pairs = Query::new(&ocel)
    ///     .events()
    ///     .with_activity("pay")
    ///     .bind(payment)
    ///     .objects()
    ///     .events()
    ///     .after(payment.time())
    ///     .bind("later")
    ///     .collect()?;
    /// // p1 with p2, p1 with s1, and p2 with s1.
    /// assert_eq!(pairs.num_rows(), 3);
    /// assert!(pairs.column_by_name("payment.id").is_some());
    /// assert!(pairs.column_by_name("later.activity").is_some());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn bind(&self, binding: impl Into<BindingSpec<S>>) -> Self {
        self.then(Step::Bind(binding.into().bound))
    }

    /// Returns the records as one Arrow batch.
    ///
    /// | Record | Columns |
    /// |---|---|
    /// | Event | `id`, `activity`, `time` |
    /// | Object | `id`, `otype` |
    /// | Link | `event`, `object`, `qualifier` |
    /// | Relation | `source`, `target`, `qualifier` |
    ///
    /// The columns of each record kept by [`Self::bind`] come first and start
    /// with its name and a dot, such as `order.id`. The last record follows
    /// without a name, unless it is kept itself. Only `qualifier` and included
    /// attributes can be null.
    ///
    /// The rows have no particular order. The columns do not depend on the rows,
    /// so an empty result has them as well. Each call runs the query again, and
    /// the batch does not borrow the log.
    ///
    /// # Errors
    ///
    /// Returns [`QueryError::UnknownActivity`], [`QueryError::UnknownOType`] or
    /// [`QueryError::UnknownField`] for a name that the log does not declare,
    /// [`QueryError::AmbiguousField`] or [`QueryError::FieldTypeMismatch`] for an
    /// attribute of another type, and [`QueryError::InvalidPlan`] for steps or
    /// names that do not fit together. They do not depend on whether any record
    /// matches. An unknown ID or qualifier is no error and matches nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// use arrow_array::cast::AsArray;
    /// use oceldb::{OCEL, Query, QueryError};
    ///
    /// let ocel = OCEL::builder().object("o1", "order").build()?;
    ///
    /// let objects = Query::new(&ocel).objects();
    /// let batch = objects.collect()?;
    /// let ids = batch.column_by_name("id").unwrap().as_string::<i64>();
    /// assert_eq!(ids.value(0), "o1");
    ///
    /// let typo = objects.with_otype("ordr").collect();
    /// assert!(matches!(typo, Err(QueryError::UnknownOType(_))));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn collect(&self) -> Result<RecordBatch, QueryError> {
        collect(&self.path, &self.origin.ocel.log)
    }
}
