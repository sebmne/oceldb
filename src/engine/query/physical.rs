//! The read-only contract between planning and execution. All keys belong
//! to the borrowed snapshot. Text literals borrow the logical plan. All
//! references to named and local roles use numeric slots here.

use std::sync::Arc;

use super::logical::expr::{Cardinality, Comparison, Property, TimeSource};
use super::logical::{Endpoint, Role, Sort};
use crate::engine::key_set::KeySet;
use crate::store::{A, E, FE, FO, Key, O, Q, Snapshot, T};
use crate::{DataType, Value};

/// One prepared traversal. A run supplies its own cursor and output buffers.
pub(super) struct ExecutionPlan<'a> {
    pub(super) store: &'a Snapshot,
    pub(super) scan: RootScan,
    pub(super) program: Vec<Instruction<'a>>,
    /// Final traversal role, independent of the retained Arrow columns.
    pub(super) result: Role,
    pub(super) outputs: Vec<Output<'a>>,
    pub(super) role_count: usize,
    pub(super) occurrence_ids: bool,
    pub(super) projection_count: usize,
}

/// One group of Arrow columns. Only an unbound final role has no prefix.
pub(super) struct Output<'a> {
    pub(super) role: Role,
    pub(super) sort: Sort,
    pub(super) name: Option<&'a str>,
    pub(super) fields: Vec<OutputField<'a>>,
}

/// One additional column with a fixed type even if all values are missing.
pub(super) struct OutputField<'a> {
    pub(super) name: &'a str,
    pub(super) data_type: DataType,
    pub(super) attribute: BoundAttribute,
}

/// The first role may change when the planner reverses a prefix.
pub(super) struct RootScan {
    pub(super) role: Role,
    pub(super) source: Source,
    pub(super) edge_count: Option<EdgeCount>,
}

/// ID lookups supply distinct keys in scan order. A range scan opens a
/// fresh iterator over the entire set or a declaration's fibre.
pub(super) enum Source {
    Empty,
    Event(Option<Key<E>>),
    Object(Option<Key<O>>),
    EventKeys(Arc<[Key<E>]>),
    ObjectKeys(Arc<[Key<O>]>),
    Events {
        activity: Option<Key<A>>,
        bounds: Vec<TimeBound>,
    },
    Objects(Option<Key<T>>),
}

/// Literal bounds on the root event time, in Unix microseconds.
pub(super) enum TimeBound {
    Before(i64),
    Through(i64),
    After(i64),
    From(i64),
    At(i64),
}

/// An unknown label can never match. A missing qualifier is a valid value.
#[derive(Clone, Copy)]
pub(super) enum EdgeFilter {
    Any,
    Is(Option<Key<Q>>),
    Never,
}

/// Count a single incident fibre without binding its occurrences.
#[derive(Clone, Copy)]
pub(super) struct EdgeCount {
    pub(super) endpoint: Endpoint,
    pub(super) filter: EdgeFilter,
    pub(super) bounds: Cardinality,
}

/// Each distinct endpoint projection has its own set in the cursor.
#[derive(Clone, Copy)]
pub(super) struct Projection(pub(super) usize);

/// How to handle multiple occurrences reaching the same endpoint.
#[derive(Clone, Copy)]
pub(super) enum FollowProjection {
    KeepAll,
    Distinct(Projection),
    /// Equal endpoints are adjacent in a single ordered fibre.
    Consecutive,
}

/// A single prepared object-to-object step, reused at every depth.
pub(super) struct Reach<'a> {
    pub(super) input: Role,
    pub(super) body: Vec<Instruction<'a>>,
    pub(super) end: Role,
    pub(super) max_depth: usize,
    pub(super) projection: Option<Projection>,
}

pub(super) enum Instruction<'a> {
    /// Enter or leave an inlined step, optionally projecting its result.
    Assign {
        from: Role,
        to: Role,
        projection: Option<Projection>,
    },
    Reach {
        from: Role,
        to: Role,
        step: Box<Reach<'a>>,
    },
    /// Clear the previous endpoint before visiting a new ordered fibre.
    ResetPrevious(Role),
    /// Reset local sets for a new retained tuple or relative path input.
    Begin(std::ops::Range<usize>),
    Filter(BoundPredicate<'a>),
    /// Short-circuit a compound filter, starting at its first test.
    Branch(Vec<Decision<'a>>),
    Incident {
        from: Role,
        endpoint: Endpoint,
        to: Role,
        filter: EdgeFilter,
    },
    Follow {
        from: Role,
        endpoint: Endpoint,
        to: Role,
        projection: FollowProjection,
    },
}

/// A leaf must match the requested truth value. Unknown matches
/// neither true nor false.
pub(super) struct Decision<'a> {
    pub(super) test: BoundPredicate<'a>,
    pub(super) expected: bool,
    pub(super) pass: Target,
    pub(super) fail: Target,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Target {
    Test(usize),
    Accept,
    Reject,
}

/// One entry per activity or object type. Repeated reads of a field
/// share the same lookup table, even across roles and lookup times.
pub(super) type FieldMap<F> = Arc<[Option<Key<F>>]>;

pub(super) enum BoundAttribute {
    Event(Role, FieldMap<FE>),
    Object(Role, FieldMap<FO>, TimeSource<Role>),
}

/// Properties and literals need no catalogue lookup. Keep the larger
/// attribute bindings out of the instruction stream for ordinary queries.
pub(super) enum Operand<'a> {
    Property(Role, Property),
    Literal(Value<'a>),
    Attribute(Box<BoundAttribute>),
}

/// Catalogue names have been resolved even in branches that may never run.
pub(super) enum BoundPredicate<'a> {
    Constant(bool),
    Activity(Role, Key<A>),
    OType(Role, Key<T>),
    Id(Role, &'a str),
    /// The positions belong to the referenced role's event or object domain.
    IdIn(Role, KeySet),
    Qualifier(Role, Option<Key<Q>>),
    Missing(Role),
    Compare(Operand<'a>, Comparison, Operand<'a>),
    IsNull(Box<BoundAttribute>),
    EdgeCount(Role, EdgeCount),
    /// The first complete match settles presence and absence alike.
    Exists {
        path: Vec<Instruction<'a>>,
        expected: bool,
    },
    /// Every complete match has a distinct destination.
    Count {
        path: Vec<Instruction<'a>>,
        bounds: Cardinality,
    },
    /// Several matches may reach the same final record.
    CountDistinct {
        path: Vec<Instruction<'a>>,
        key: Role,
        bounds: Cardinality,
    },
}
