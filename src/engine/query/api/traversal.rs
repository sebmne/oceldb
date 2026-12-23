//! Typed navigation. Main traversals project to each destination.
//! Relative paths keep the surrounding roles visible until the path ends.

use super::binding::IntoBinding;
use super::{Condition, Path, Var};
use crate::query::logical::{Endpoint, Op, Plan, Retention, Role, Scan, Sort, Step};
use crate::query::physical::ExecutionPlan;
use crate::query::{QueryError, RecordBatch, execute, planner};
use crate::store::{E, Key, O, Snapshot};
use crate::{Direction, OCEL};
use std::cell::Cell;

/// A reusable starting point for traversals over one [`OCEL`].
///
/// Each call to [`events`](Self::events) or [`objects`](Self::objects)
/// creates an independent plan. The traversal borrows the OCEL directly
/// and can outlive the query that created it.
#[derive(Clone, Copy, Debug)]
pub struct Query<'a> {
    ocel: &'a OCEL,
}

impl<'a> Query<'a> {
    /// Borrows the OCEL without scanning it.
    pub fn new(ocel: &'a OCEL) -> Self {
        Self { ocel }
    }

    /// Starts a traversal at all events.
    pub fn events(&self) -> Traversal<'a, EventVar> {
        self.scan(Scan::Events, EventVar)
    }

    /// Starts a traversal at all objects.
    pub fn objects(&self) -> Traversal<'a, ObjectVar> {
        self.scan(Scan::Objects, ObjectVar)
    }

    fn scan<S>(&self, scan: fn(Role) -> Scan, bind: fn(Role) -> S) -> Traversal<'a, S> {
        let root = Role(0);
        Traversal {
            ocel: self.ocel,
            plan: Plan {
                scan: scan(root),
                ops: Vec::new(),
                role_count: 1,
                occurrence_ids: false,
            },
            current: bind(root),
        }
    }
}

/// A symbolic event in a traversal. An [`Event`](crate::Event) represents
/// a concrete record in the OCEL.
#[derive(Clone, Copy, Debug)]
pub struct EventVar(pub(super) Role);

/// A symbolic object in a traversal.
#[derive(Clone, Copy, Debug)]
pub struct ObjectVar(pub(super) Role);

/// A symbolic occurrence of an event–object link.
#[derive(Clone, Copy, Debug)]
pub struct LinkVar(pub(super) Role);

/// A symbolic occurrence of a directed object–object relation.
#[derive(Clone, Copy, Debug)]
pub struct RelationVar(pub(super) Role);

/// A logical graph traversal whose current role has type `S`.
///
/// Navigation consumes the traversal and extends its plan in place.
/// Clone a traversal to branch from the same prefix. Cloning copies the
/// plan and shares the borrowed OCEL.
#[derive(Clone, Debug)]
#[must_use = "building a traversal only describes a query"]
pub struct Traversal<'a, S> {
    ocel: &'a OCEL,
    plan: Plan,
    current: S,
}

impl<'a, S> Traversal<'a, S> {
    /// Validate the complete traversal before opening any output stream.
    fn prepare(&self) -> Result<ExecutionPlan<'_>, QueryError> {
        planner::prepare(&self.ocel.store, &self.plan)
    }

    /// Keys are local to a single snapshot. A closure can capture a
    /// traversal from another OCEL, even when both logs have the same IDs.
    fn prepare_for(&self, store: &Snapshot) -> Result<ExecutionPlan<'_>, QueryError> {
        if !std::ptr::eq(self.ocel.store.as_ref(), store) {
            return Err(QueryError::InvalidPlan(
                "the traversal belongs to a different OCEL".into(),
            ));
        }
        self.prepare()
    }

    /// Adds an `occurrence_id` column to each link and relation in the result.
    ///
    /// The non-null Arrow `UInt32` identifies a recorded occurrence within
    /// this OCEL and edge kind, even when endpoints and qualifiers coincide.
    /// Traversing the same edge in either direction yields the same ID.
    /// IDs are local to the store and can change on reimport.
    ///
    /// This affects output only. Bind an edge before following it to
    /// retain its identity in the result.
    pub fn with_occurrence_ids(mut self) -> Self {
        self.plan.occurrence_ids = true;
        self
    }

    /// Executes the traversal and returns its matches in one Arrow batch.
    ///
    /// Bindings contribute columns in binding order, prefixed with the
    /// name and a dot, for example `order.id`. An unbound final role adds
    /// its columns last, without a prefix. A bound final role appears once.
    ///
    /// | Role | Columns |
    /// |---|---|
    /// | Event | `id`, `activity`, `time` |
    /// | Object | `id`, `otype` |
    /// | Link | `event`, `object`, `qualifier` |
    /// | Relation | `source`, `target`, `qualifier` |
    ///
    /// Endpoints are external IDs. Text uses `LargeUtf8`, time is a UTC
    /// timestamp in microseconds. Qualifiers and included attributes are
    /// nullable. Each binding's attributes follow its standard columns in
    /// request order, with the same prefix.
    /// Parallel occurrences can produce identical rows. Use
    /// [`with_occurrence_ids`](Self::with_occurrence_ids) to distinguish them.
    /// Following them to the same endpoint returns it once per tuple
    /// of retained roles.
    ///
    /// Each call evaluates the plan afresh. The entire result must fit in
    /// memory. It owns its buffers and can outlive the OCEL. To process
    /// the result incrementally, use [`batches`](Self::batches).
    ///
    /// # Errors
    ///
    /// Returns a [`QueryError`] for an invalid plan, an undeclared activity
    /// or object type, an unknown, ambiguous or mistyped field,
    /// or a failure to build the Arrow batch.
    /// More than 64 nested relative paths yield [`QueryError::InvalidPlan`].
    /// Unknown IDs and qualifier texts simply match no records.
    pub fn collect(&self) -> Result<RecordBatch, QueryError> {
        execute::collect(&self.prepare()?)
    }

    /// Yields nonempty Arrow batches of up to 4,096 rows each.
    ///
    /// The iterator is [`Send`], borrows the traversal and fills one batch per call to
    /// [`next`](Iterator::next). Dropping it stops execution. Each batch
    /// owns its buffers and can outlive the OCEL.
    ///
    /// Order, multiplicities and schema match [`collect`](Self::collect).
    /// Deduplication spans all batches of a run. An empty result yields
    /// no batches.
    ///
    /// # Errors
    ///
    /// Planning errors are returned before the iterator is created.
    /// If building a batch fails, iteration returns the error once and ends.
    pub fn batches(
        &self,
    ) -> Result<impl Iterator<Item = Result<RecordBatch, QueryError>> + Send + '_, QueryError> {
        Ok(execute::batches(self.prepare()?))
    }

    /// Restricts the current matches without changing their identities.
    ///
    /// The closure runs once while building the plan. It receives a symbolic
    /// [`Var`] and returns a [`Condition`]. For example, a traversal over events
    /// accepts `filter(|e| e.activity().eq("ship"))`. Each call has a separate
    /// scope shared with the paths inside it. Independent filters cannot
    /// exchange variables. Use a typed [binding](super::binding) to refer
    /// to a retained role in a later filter.
    /// The plan owns the condition and any captured string literals.
    pub fn filter(mut self, build: impl for<'s> FnOnce(Var<'s, S>) -> Condition<'s>) -> Self
    where
        S: Copy,
    {
        let next = Cell::from_mut(&mut self.plan.role_count);
        let condition = build(Var::new(self.current, next));
        self.plan.ops.push(Op::Filter(condition.predicate));
        self
    }

    fn current(&self) -> &S {
        &self.current
    }

    fn navigate<T>(mut self, from: Role, step: Step, bind: fn(Role) -> T) -> Traversal<'a, T> {
        let to = Role(self.plan.role_count);
        self.plan.role_count += 1;
        self.plan.ops.push(Op::Navigate {
            from,
            step,
            to,
            retention: Retention::Replace,
        });
        Traversal {
            ocel: self.ocel,
            plan: self.plan,
            current: bind(to),
        }
    }
}

impl Traversal<'_, EventVar> {
    /// Stream the final event of each match without materializing Arrow rows.
    pub(in crate::engine) fn keys(
        &self,
        store: &Snapshot,
    ) -> Result<impl Iterator<Item = Key<E>> + Send + '_, QueryError> {
        Ok(execute::event_keys(self.prepare_for(store)?))
    }
}

impl Traversal<'_, ObjectVar> {
    /// Stream the final object of each match without materializing Arrow rows.
    pub(in crate::engine) fn keys(
        &self,
        store: &Snapshot,
    ) -> Result<impl Iterator<Item = Key<O>> + Send + '_, QueryError> {
        Ok(execute::object_keys(self.prepare_for(store)?))
    }

    /// Visits objects reachable in `1..=max_depth` repetitions of `step`.
    ///
    /// The closure runs once to build an object-to-object path. One step
    /// can cross several edges, for example `|o| o.events_via("FROM").objects_via("TO")`.
    /// Filters inside the closure apply at every step. Filters after
    /// `reachable` apply only to the resulting objects.
    ///
    /// Each start is explored breadth-first in encounter order. An object
    /// appears once per tuple of retained roles. Bind the start first to
    /// keep separate results for each origin. A cycle can reach its own
    /// start. A depth of zero yields no objects and still validates the path.
    pub fn reachable(
        mut self,
        max_depth: usize,
        step: impl for<'p> FnOnce(Var<'p, ObjectVar>) -> Path<'p, ObjectVar>,
    ) -> Self {
        let from = self.current.0;
        let next = Cell::from_mut(&mut self.plan.role_count);
        let step = super::path::reach(next, max_depth, step);
        self.navigate(from, step, ObjectVar)
    }
}

macro_rules! bind_role {
    ($marker:ident, $sort:ident) => {
        impl From<$marker> for Role {
            fn from(marker: $marker) -> Self {
                marker.0
            }
        }

        impl Traversal<'_, $marker> {
            /// Retains this role in the result and keeps it visible in later filters.
            ///
            /// Pass a name such as `"order"`, or a typed [binding](super::binding)
            /// to read its properties later. Navigation continues from this role.
            /// Subsequent destinations are distinct per combination of retained
            /// records. The plan owns the name and accepts `String`, `&String` and `&str`.
            ///
            /// Event and object bindings can request extra Arrow columns with
            /// [`include`](super::binding::Binding::include) and
            /// [`include_at`](super::binding::Binding::include_at).
            /// Bind each role at most once. Names must be unique, nonempty and
            /// contain no dots. Execution reports violations as [`QueryError::InvalidPlan`].
            pub fn bind(mut self, binding: impl IntoBinding<$marker>) -> Self {
                let binding = binding.into_spec();
                self.plan.ops.push(Op::Bind {
                    role: self.current.0,
                    sort: Sort::$sort,
                    name: binding.name,
                    fields: binding.fields,
                });
                self
            }
        }
    };
}

bind_role!(EventVar, Event);
bind_role!(ObjectVar, Object);
bind_role!(LinkVar, Link);
bind_role!(RelationVar, Relation);

// One set of typed steps for the main traversal and relative paths.
// Each receiver defines how to read its current role and extend its plan.
macro_rules! navigation {
    ($input:ident => $output:ident) => {
        impl<'a> $input<'a, EventVar> {
            /// Visits every link occurrence attached to the current events.
            pub fn links(self) -> $output<'a, LinkVar> {
                let event = self.current().0;
                self.navigate(event, Step::Reverse(Endpoint::LinkEvent), LinkVar)
            }
        }

        impl<'a> $input<'a, ObjectVar> {
            /// Visits every link occurrence attached to the current objects.
            pub fn links(self) -> $output<'a, LinkVar> {
                let object = self.current().0;
                self.navigate(object, Step::Reverse(Endpoint::LinkObject), LinkVar)
            }

            /// Visits relations whose source (`Outgoing`) or target (`Incoming`)
            /// is a current object. The recorded orientation stays unchanged.
            pub fn relations(self, direction: Direction) -> $output<'a, RelationVar> {
                let object = self.current().0;
                let endpoint = match direction {
                    Direction::Outgoing => Endpoint::RelationSource,
                    Direction::Incoming => Endpoint::RelationTarget,
                };
                self.navigate(object, Step::Reverse(endpoint), RelationVar)
            }
        }

        impl<'a> $input<'a, LinkVar> {
            /// Follows the current links to their events.
            pub fn events(self) -> $output<'a, EventVar> {
                let link = self.current().0;
                self.navigate(link, Step::Forward(Endpoint::LinkEvent), EventVar)
            }

            /// Follows the current links to their objects.
            pub fn objects(self) -> $output<'a, ObjectVar> {
                let link = self.current().0;
                self.navigate(link, Step::Forward(Endpoint::LinkObject), ObjectVar)
            }
        }

        impl<'a> $input<'a, RelationVar> {
            /// Follows the current relations to their recorded sources.
            pub fn sources(self) -> $output<'a, ObjectVar> {
                let relation = self.current().0;
                self.navigate(relation, Step::Forward(Endpoint::RelationSource), ObjectVar)
            }

            /// Follows the current relations to their recorded targets.
            pub fn targets(self) -> $output<'a, ObjectVar> {
                let relation = self.current().0;
                self.navigate(relation, Step::Forward(Endpoint::RelationTarget), ObjectVar)
            }
        }
    };
}

navigation!(Traversal => Traversal);
navigation!(Var => Path);
navigation!(Path => Path);
