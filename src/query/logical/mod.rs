//! The operators that determine which combinations of OCEL records match.

mod check;
pub(super) mod expr;

use crate::DataType;
pub(super) use check::Symbols;
use expr::{Predicate, RoleRef, TimeSource};

/// A variable in a plan, independent of record IDs and output names.
/// Two roles of the same sort may bind the very same record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Role(pub(super) usize);

/// Links and relations have occurrence identity, even with equal endpoints.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Sort {
    Event,
    Object,
    Link,
    Relation,
}

/// One full input set. Only the outer plan introduces a scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Scan {
    Events(Role),
    Objects(Role),
}

/// The four endpoint functions of the OCEL graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Endpoint {
    LinkEvent,
    LinkObject,
    RelationSource,
    RelationTarget,
}

impl Endpoint {
    fn sorts(self) -> (Sort, Sort) {
        match self {
            Self::LinkEvent => (Sort::Link, Sort::Event),
            Self::LinkObject => (Sort::Link, Sort::Object),
            Self::RelationSource | Self::RelationTarget => (Sort::Relation, Sort::Object),
        }
    }
}

/// A function maps an occurrence to its endpoint. Its preimage visits
/// occurrences incident at that endpoint, preserving their orientation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    Forward(Endpoint),
    Reverse(Endpoint),
}

impl Step {
    /// Returns the required input sort and the sort of the new role.
    pub(super) fn sorts(self) -> (Sort, Sort) {
        match self {
            Self::Forward(endpoint) => endpoint.sorts(),
            Self::Reverse(endpoint) => {
                let (occurrence, record) = endpoint.sorts();
                (record, occurrence)
            }
        }
    }
}

/// How a step changes the visible roles of a match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Retention {
    /// Keep each destination once per tuple of explicitly retained roles.
    Replace,
    /// Keep the previous roles available to correlated predicates.
    Extend,
}

/// One requested output column. The enclosing binding supplies its owner.
/// A bare name gets its type from the catalogue during planning.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Included {
    pub(super) name: String,
    pub(super) data_type: Option<DataType>,
    pub(super) at: Option<TimeSource<RoleRef>>,
}

/// One step or restriction in evaluation order.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Op {
    /// Retain the current role in subsequent projections and in the output.
    Bind {
        role: Role,
        sort: Sort,
        name: String,
        fields: Vec<Included>,
    },
    /// Follow an endpoint or its preimage and bind the destination.
    Navigate {
        from: Role,
        step: Step,
        to: Role,
        retention: Retention,
    },
    /// Test a match without changing its bindings.
    Filter(Predicate),
}

/// A linear path with branches only inside path predicates.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Plan {
    pub(super) scan: Scan,
    pub(super) ops: Vec<Op>,
    /// Number of role slots allocated across the traversal and its branches.
    pub(super) role_count: usize,
    pub(super) occurrence_ids: bool,
}
