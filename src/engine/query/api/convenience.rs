//! Short forms of common filters and graph steps. Each method builds the
//! same plan as its explicit spelling.

use std::ops::{Bound, RangeBounds};

use super::binding::Binding;
use super::{EventVar, LinkVar, ObjectVar, Path, RelationVar, Scalar, Traversal, Var};
use crate::{Direction, Timestamp};

impl<S: Copy> Traversal<'_, S> {
    /// Keeps matches for which the relative path has at least one result.
    /// For example, `orders.with(|o| o.events().with_activity("pay"))`.
    pub fn with<T>(self, path: impl for<'s> FnOnce(Var<'s, S>) -> Path<'s, T>) -> Self {
        self.filter(|v| path(v).exists())
    }

    /// Keeps matches for which the relative path has no result.
    pub fn without<T>(self, path: impl for<'s> FnOnce(Var<'s, S>) -> Path<'s, T>) -> Self {
        self.filter(|v| path(v).exactly(0))
    }
}

impl<'s, S: Copy> Path<'s, S> {
    /// Requires a match on a nested path, keeping the current role.
    pub fn with<T>(self, path: impl FnOnce(Var<'s, S>) -> Path<'s, T>) -> Self {
        self.filter(|v| path(v).exists())
    }

    /// Requires a nested path to have no match, keeping the current role.
    pub fn without<T>(self, path: impl FnOnce(Var<'s, S>) -> Path<'s, T>) -> Self {
        self.filter(|v| path(v).exactly(0))
    }
}

// A main traversal opens a fresh filter scope. A relative path can
// additionally compare its events to variables from the enclosing filter.
impl Traversal<'_, EventVar> {
    /// Keeps events strictly before a timestamp or a retained event's time.
    pub fn before(self, time: impl Into<Scalar<'static, Timestamp>>) -> Self {
        self.filter(|e| e.time().lt(time.into().in_scope()))
    }

    /// Keeps events strictly after a timestamp or a retained event's time.
    pub fn after(self, time: impl Into<Scalar<'static, Timestamp>>) -> Self {
        self.filter(|e| e.time().gt(time.into().in_scope()))
    }
}

impl<'s> Path<'s, EventVar> {
    /// Keeps events strictly before a timestamp or a visible event's time.
    pub fn before(self, time: impl Into<Scalar<'s, Timestamp>>) -> Self {
        self.filter(|e| e.time().lt(time.into()))
    }

    /// Keeps events strictly after a timestamp or a visible event's time.
    pub fn after(self, time: impl Into<Scalar<'s, Timestamp>>) -> Self {
        self.filter(|e| e.time().gt(time.into()))
    }
}

macro_rules! identities {
    ($input:ident, $role:ident) => {
        impl $input<'_, $role> {
            /// Keeps records with this external ID.
            pub fn with_id(self, id: impl Into<String>) -> Self {
                self.filter(|record| record.id().eq(id))
            }

            /// Keeps records whose external ID is in the supplied list.
            ///
            /// Preserves traversal order. Unknown IDs have no effect and
            /// repeated IDs do not duplicate matches. An empty list matches nothing.
            pub fn with_ids(self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
                self.filter(|record| record.id().is_in(ids))
            }

            /// Keeps only the record identified by a previously bound role.
            pub fn matching(self, other: Binding<'_, $role>) -> Self {
                self.filter(|record| record.id().eq(other.id()))
            }

            /// Excludes the record identified by a previously bound role.
            pub fn excluding(self, other: Binding<'_, $role>) -> Self {
                self.filter(|record| !record.id().eq(other.id()))
            }
        }
    };
}

macro_rules! qualifiers {
    ($input:ident, $role:ident) => {
        impl $input<'_, $role> {
            /// Keeps edges with this qualifier. Missing qualifiers never match.
            pub fn with_qualifier(self, qualifier: impl Into<String>) -> Self {
                self.filter(|edge| edge.qualifier().eq(qualifier))
            }

            /// Keeps edges with any of the supplied qualifiers.
            pub fn with_qualifiers(
                self,
                qualifiers: impl IntoIterator<Item = impl Into<String>>,
            ) -> Self {
                self.filter(|edge| edge.qualifier().is_in(qualifiers))
            }

            /// Keeps edges with a missing qualifier. An empty string is present.
            pub fn without_qualifier(self) -> Self {
                self.filter(|edge| edge.qualifier().is_null())
            }
        }
    };
}

macro_rules! filters {
    ($input:ident) => {
        identities!($input, EventVar);
        identities!($input, ObjectVar);
        qualifiers!($input, LinkVar);
        qualifiers!($input, RelationVar);

        impl $input<'_, EventVar> {
            /// Keeps events of this activity. Execution reports an undeclared activity.
            pub fn with_activity(self, activity: impl Into<String>) -> Self {
                self.filter(|event| event.activity().eq(activity))
            }

            /// Keeps events of any listed activity. All names must be declared.
            pub fn with_activities(
                self,
                activities: impl IntoIterator<Item = impl Into<String>>,
            ) -> Self {
                self.filter(|event| event.activity().is_in(activities))
            }

            /// Keeps events in a timestamp range. `start..end` excludes the end,
            /// `start..=end` includes it, and `..` leaves the traversal unchanged.
            pub fn during(self, range: impl RangeBounds<Timestamp>) -> Self {
                let events = match range.start_bound() {
                    Bound::Included(&t) => self.filter(|e| e.time().ge(t)),
                    Bound::Excluded(&t) => self.after(t),
                    Bound::Unbounded => self,
                };
                match range.end_bound() {
                    Bound::Included(&t) => events.filter(|e| e.time().le(t)),
                    Bound::Excluded(&t) => events.before(t),
                    Bound::Unbounded => events,
                }
            }
        }

        impl $input<'_, ObjectVar> {
            /// Keeps objects of this type. Execution reports an undeclared type.
            pub fn with_otype(self, otype: impl Into<String>) -> Self {
                self.filter(|object| object.otype().eq(otype))
            }

            /// Keeps objects of any listed type. All names must be declared.
            pub fn with_otypes(self, otypes: impl IntoIterator<Item = impl Into<String>>) -> Self {
                self.filter(|object| object.otype().is_in(otypes))
            }
        }
    };
}

filters!(Traversal);
filters!(Path);

// A variable starts a relative path. Every subsequent step stays on it.
macro_rules! shortcuts {
    ($input:ident => $output:ident) => {
        impl<'a> $input<'a, EventVar> {
            /// Visits linked objects via `links().objects()`.
            pub fn objects(self) -> $output<'a, ObjectVar> {
                self.links().objects()
            }

            /// Visits objects through links with the given qualifier.
            pub fn objects_via(self, qualifier: impl Into<String>) -> $output<'a, ObjectVar> {
                self.links().with_qualifier(qualifier).objects()
            }
        }

        impl<'a> $input<'a, ObjectVar> {
            /// Visits linked events via `links().events()`.
            pub fn events(self) -> $output<'a, EventVar> {
                self.links().events()
            }

            /// Visits events through links with the given qualifier.
            pub fn events_via(self, qualifier: impl Into<String>) -> $output<'a, EventVar> {
                self.links().with_qualifier(qualifier).events()
            }

            /// Follows outgoing relations to their targets.
            pub fn targets(self) -> $output<'a, ObjectVar> {
                self.relations(Direction::Outgoing).targets()
            }

            /// Follows outgoing relations with the given qualifier to their targets.
            pub fn targets_via(self, qualifier: impl Into<String>) -> $output<'a, ObjectVar> {
                self.relations(Direction::Outgoing)
                    .with_qualifier(qualifier)
                    .targets()
            }

            /// Follows incoming relations to their sources.
            pub fn sources(self) -> $output<'a, ObjectVar> {
                self.relations(Direction::Incoming).sources()
            }

            /// Follows incoming relations with the given qualifier to their sources.
            pub fn sources_via(self, qualifier: impl Into<String>) -> $output<'a, ObjectVar> {
                self.relations(Direction::Incoming)
                    .with_qualifier(qualifier)
                    .sources()
            }
        }
    };
}

shortcuts!(Traversal => Traversal);
shortcuts!(Var => Path);
shortcuts!(Path => Path);
