//! Depth-first search over an explicit stack of unfinished fibres.
//! A long chain grows the stack of walks on the heap. Only a nested
//! predicate or repeated path needs a new Rust call frame.

use super::Record;
use super::expansions::Expansions;
use super::reach::{Search, SearchCache};
use super::seen::Seen;
use crate::query::logical::{Endpoint, Role};
use crate::query::physical::{EdgeCount, EdgeFilter, ExecutionPlan, FollowProjection, Instruction};
use crate::store::{E, L, O, R, Snapshot, Walk};

/// A suspended search sits above the unfinished fibres of its current
/// step. Pop it before resuming the step, then restore it on each yield.
/// Store an instruction index so a streaming cursor never borrows its plan.
enum Pending<'a> {
    Edges(Fibre<'a>),
    Reach { index: usize, search: Box<Search> },
}

struct Fibre<'a> {
    edges: Edges<'a>,
    filter: EdgeFilter,
    to: Role,
    resume: usize,
}

enum Edges<'a> {
    Links(Walk<'a, L, E, O>),
    Relations(Walk<'a, R, O, O>),
}

impl Edges<'_> {
    /// Skip rejected occurrences before binding a row or resuming the path.
    #[inline]
    fn next(&mut self, store: &Snapshot, filter: EdgeFilter) -> Option<Record> {
        match self {
            Self::Links(links) => match filter {
                EdgeFilter::Any => links.next(),
                EdgeFilter::Is(key) => links.find(|&(l, ..)| store.link_qualifier_key(l) == key),
                EdgeFilter::Never => None,
            }
            .map(|(l, e, o)| Record::Link(l, e, o)),
            Self::Relations(relations) => match filter {
                EdgeFilter::Any => relations.next(),
                EdgeFilter::Is(key) => {
                    relations.find(|&(r, ..)| store.relation_qualifier_key(r) == key)
                }
                EdgeFilter::Never => None,
            }
            .map(|(r, s, t)| Record::Relation(r, s, t)),
        }
    }
}

impl Record {
    /// A single incidence test needs no new slots or backtracking state.
    #[inline]
    pub(super) fn matches_edges(self, store: &Snapshot, test: EdgeCount) -> bool {
        let count = match (self.incident(store, test.endpoint), test.filter) {
            (_, EdgeFilter::Never) => 0,
            (Edges::Links(links), EdgeFilter::Any) => links.len(),
            (Edges::Relations(relations), EdgeFilter::Any) => relations.len(),
            (Edges::Links(links), EdgeFilter::Is(key)) => links
                .keys()
                .filter(|&l| store.link_qualifier_key(l) == key)
                .take(test.bounds.limit())
                .count(),
            (Edges::Relations(relations), EdgeFilter::Is(key)) => relations
                .keys()
                .filter(|&r| store.relation_qualifier_key(r) == key)
                .take(test.bounds.limit())
                .count(),
        };
        test.bounds.accepts(count)
    }

    #[inline]
    fn incident(self, store: &Snapshot, endpoint: Endpoint) -> Edges<'_> {
        match (self, endpoint) {
            (Self::Event(e), Endpoint::LinkEvent) => Edges::Links(store.links_of_event(e)),
            (Self::Object(o), Endpoint::LinkObject) => Edges::Links(store.links_of_object(o)),
            (Self::Object(o), Endpoint::RelationSource) => {
                Edges::Relations(store.relations_from(o))
            }
            (Self::Object(o), Endpoint::RelationTarget) => Edges::Relations(store.relations_to(o)),
            _ => unreachable!("validated incident edge"),
        }
    }

    fn follow(self, endpoint: Endpoint) -> Self {
        match (self, endpoint) {
            (Self::Link(_, e, _), Endpoint::LinkEvent) => Self::Event(e),
            (Self::Link(_, _, o), Endpoint::LinkObject) => Self::Object(o),
            (Self::Relation(_, s, _), Endpoint::RelationSource) => Self::Object(s),
            (Self::Relation(_, _, t), Endpoint::RelationTarget) => Self::Object(t),
            _ => unreachable!("validated endpoint"),
        }
    }
}

/// Reset both sets together when a retained tuple changes.
#[derive(Default)]
pub(super) struct ProjectionState {
    pub(super) seen: Seen,
    pub(super) expanded: Expansions,
}

/// Each navigation writes a fresh slot. Validation prevents sibling paths
/// from reading each other's slots, so backtracking requires no row copies.
pub(super) struct Cursor<'a> {
    pub(super) store: &'a Snapshot,
    slots: Vec<Option<Record>>,
    pub(super) projections: Vec<ProjectionState>,
    pending: Vec<Pending<'a>>,
    searches: SearchCache,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(plan: &ExecutionPlan<'a>) -> Self {
        Self {
            store: plan.store,
            slots: vec![None; plan.role_count],
            projections: (0..plan.projection_count)
                .map(|_| ProjectionState::default())
                .collect(),
            pending: Vec::new(),
            searches: SearchCache::default(),
        }
    }

    pub(super) fn get(&self, role: Role) -> Record {
        self.slots[role.0].expect("validated role is bound before use")
    }

    pub(super) fn set(&mut self, role: Role, record: Record) {
        self.slots[role.0] = Some(record);
    }

    /// Resume the outer traversal immediately after its previous match.
    /// An open fibre takes priority over the next root. Nested path
    /// tests always finish before a row can be yielded.
    pub(super) fn next_match(
        &mut self,
        plan: &ExecutionPlan<'_>,
        roots: &mut dyn Iterator<Item = Record>,
    ) -> bool {
        self.next_from(&plan.program, 0, plan.scan.role, || roots.next())
    }

    /// Resume a suspended match before requesting another input. A search
    /// uses the same loop with a queue of objects instead of a root scan.
    pub(super) fn next_from(
        &mut self,
        program: &[Instruction<'_>],
        base: usize,
        input: Role,
        mut next_input: impl FnMut() -> Option<Record>,
    ) -> bool {
        loop {
            let start = match self.backtrack(program, base) {
                Some(index) => index,
                None => {
                    let Some(record) = next_input() else {
                        return false;
                    };
                    self.set(input, record);
                    0
                }
            };
            if self.advance(program, start) {
                return true;
            }
        }
    }

    /// Search only the fibres opened by this call. Stopping at a count
    /// threshold leaves every outer iterator exactly in place.
    pub(super) fn walk(
        &mut self,
        ops: &[Instruction<'_>],
        mut stop: impl FnMut(&Self) -> bool,
    ) -> bool {
        let base = self.pending.len();
        let mut start = 0;
        loop {
            if self.advance(ops, start) && stop(self) {
                for pending in self.pending.drain(base..) {
                    if let Pending::Reach { search, .. } = pending {
                        self.searches.recycle(search);
                    }
                }
                return true;
            }
            let Some(next) = self.backtrack(ops, base) else {
                return false;
            };
            start = next;
        }
    }

    /// Run until a filter rejects the binding, an edge choice is needed,
    /// or the end of the path is reached.
    fn advance(&mut self, ops: &[Instruction<'_>], start: usize) -> bool {
        for (index, op) in ops.iter().enumerate().skip(start) {
            match op {
                Instruction::ResetPrevious(role) => self.slots[role.0] = None,
                Instruction::Begin(range) => {
                    // Backtracking within this scope resumes after Begin.
                    self.projections[range.clone()].fill_with(ProjectionState::default);
                }
                Instruction::Filter(test) => {
                    if test.evaluate(self) != Some(true) {
                        return false;
                    }
                }
                Instruction::Branch(decisions) => {
                    if !super::predicate::matches(decisions, self) {
                        return false;
                    }
                }
                Instruction::Incident {
                    from,
                    endpoint,
                    to,
                    filter,
                } => {
                    self.pending.push(Pending::Edges(Fibre {
                        edges: self.get(*from).incident(self.store, *endpoint),
                        filter: *filter,
                        to: *to,
                        resume: index + 1,
                    }));
                    return false;
                }
                Instruction::Reach { from, .. } => {
                    let Record::Object(origin) = self.get(*from) else {
                        unreachable!()
                    };
                    let search = self.searches.start(self.pending.len(), origin);
                    self.pending.push(Pending::Reach { index, search });
                    return false;
                }
                Instruction::Assign {
                    from,
                    to,
                    projection,
                } => {
                    let record = self.get(*from);
                    if let Some(slot) = projection
                        && !self.projections[slot.0].seen.insert(self.store, record)
                    {
                        return false;
                    }
                    self.set(*to, record);
                }
                Instruction::Follow {
                    from,
                    endpoint,
                    to,
                    projection,
                } => {
                    let record = self.get(*from).follow(*endpoint);
                    let fresh = match projection {
                        FollowProjection::KeepAll => true,
                        FollowProjection::Consecutive => self.slots[to.0] != Some(record),
                        FollowProjection::Distinct(slot) => {
                            self.projections[slot.0].seen.insert(self.store, record)
                        }
                    };
                    if !fresh {
                        return false;
                    }
                    self.set(*to, record);
                }
            }
        }
        true
    }

    fn backtrack(&mut self, ops: &[Instruction<'_>], base: usize) -> Option<usize> {
        while self.pending.len() > base {
            match self.pending.last_mut()? {
                Pending::Edges(pending) => {
                    if let Some(edge) = pending.edges.next(self.store, pending.filter) {
                        self.slots[pending.to.0] = Some(edge);
                        return Some(pending.resume);
                    }
                    self.pending.pop();
                }
                Pending::Reach { .. } => {
                    let Some(Pending::Reach { index, mut search }) = self.pending.pop() else {
                        unreachable!()
                    };
                    let Instruction::Reach { step, to, .. } = &ops[index] else {
                        unreachable!()
                    };
                    if let Some(record) = search.next(self, step) {
                        self.set(*to, record);
                        self.pending.push(Pending::Reach { index, search });
                        return Some(index + 1);
                    }
                    self.searches.recycle(search);
                }
            }
        }
        None
    }
}
