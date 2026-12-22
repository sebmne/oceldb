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

/// Navigate an endpoint in either direction or repeat an object path.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Step {
    Forward(Endpoint),
    Reverse(Endpoint),
    Reach(Box<Repeat>),
}

/// The input role changes on each iteration. All roles inside the body
/// are local, including its endpoint. Only the destination escapes.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Repeat {
    pub(super) input: Role,
    pub(super) body: Vec<Op>,
    pub(super) end: Role,
    pub(super) max_depth: usize,
    nesting: usize,
}

impl Step {
    pub(super) fn reach(input: Role, mut body: Vec<Op>, end: Role, max_depth: usize) -> Self {
        let nesting = path_depth(&body);
        // Keep invalid plans safe to clone and drop until validation.
        if nesting > expr::MAX_PATH_DEPTH {
            body.clear();
        }
        Self::Reach(Box::new(Repeat {
            input,
            body,
            end,
            max_depth,
            nesting,
        }))
    }

    /// Returns the required input sort and the sort of the new role.
    pub(super) fn sorts(&self) -> (Sort, Sort) {
        match self {
            Self::Reach(_) => (Sort::Object, Sort::Object),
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
    /// Apply one step and bind the destination.
    Navigate {
        from: Role,
        step: Step,
        to: Role,
        retention: Retention,
    },
    /// Test a match without changing its bindings.
    Filter(Predicate),
}

/// Return the final role if the path has an earlier endpoint worth
/// projecting. A path starts with a navigation from a fixed input, so
/// following an outer edge as its very first step cannot yield duplicates.
pub(super) fn end_after_intermediate(ops: &[Op]) -> Option<Role> {
    let mut steps = ops.iter().skip(1).rev().filter_map(|op| match op {
        Op::Navigate { step, to, .. } => Some((step, *to)),
        _ => None,
    });
    let (_, end) = steps.next()?;
    steps
        .any(|(step, _)| matches!(step, Step::Forward(_)))
        .then_some(end)
}

/// Only nested programs consume call frames. Repeating the same step
/// any number of times contributes just one level.
fn path_depth(ops: &[Op]) -> usize {
    ops.iter()
        .filter_map(|op| match op {
            Op::Filter(predicate) => Some(predicate.depth()),
            Op::Navigate {
                step: Step::Reach(repeat),
                ..
            } => Some(repeat.nesting),
            _ => None,
        })
        .max()
        .unwrap_or(0)
        + 1
}

/// A linear traversal with subprograms for predicates and repeated paths.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Plan {
    pub(super) scan: Scan,
    pub(super) ops: Vec<Op>,
    /// Number of role slots allocated across the traversal and its branches.
    pub(super) role_count: usize,
    pub(super) occurrence_ids: bool,
}
