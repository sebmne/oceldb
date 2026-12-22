//! Depth-first search over an explicit stack of unfinished fibres.
//! A long chain grows the stack of walks on the heap. Only a nested
//! path predicate needs a new Rust call frame.

use super::Record;
use super::seen::Seen;
use crate::query::logical::{Endpoint, Role};
use crate::query::physical::{EdgeCount, EdgeFilter, ExecutionPlan, Instruction};
use crate::store::{E, L, O, R, Snapshot, Walk};

/// One pending fan-out. After choosing an edge, resume just past the
/// instruction that opened the fibre.
struct Pending<'a> {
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

/// Each navigation writes a fresh slot. Validation prevents sibling paths
/// from reading each other's slots, so backtracking requires no row copies.
pub(super) struct Cursor<'a> {
    pub(super) store: &'a Snapshot,
    slots: Vec<Option<Record>>,
    // One set per endpoint projection, scoped to the preceding bindings.
    seen: Vec<Seen>,
    pending: Vec<Pending<'a>>,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(plan: &ExecutionPlan<'a>) -> Self {
        Self {
            store: plan.store,
            slots: vec![None; plan.role_count],
            seen: (0..plan.projection_count)
                .map(|_| Seen::default())
                .collect(),
            pending: Vec::new(),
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
        loop {
            let start = match self.backtrack(0) {
                Some(index) => index,
                None => {
                    let Some(record) = roots.next() else {
                        return false;
                    };
                    self.set(plan.scan.role, record);
                    0
                }
            };
            if self.advance(&plan.program, start) {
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
                self.pending.truncate(base);
                return true;
            }
            let Some(next) = self.backtrack(base) else {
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
                Instruction::Begin(range) => {
                    // Depth-first search finishes a tuple before starting
                    // the next. Backtracking within it resumes after Begin.
                    self.seen[range.clone()].fill_with(Seen::default);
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
                    self.pending.push(Pending {
                        edges: self.get(*from).incident(self.store, *endpoint),
                        filter: *filter,
                        to: *to,
                        resume: index + 1,
                    });
                    return false;
                }
                Instruction::Follow {
                    from,
                    endpoint,
                    to,
                    projection,
                } => {
                    let record = self.get(*from).follow(*endpoint);
                    if let Some(slot) = projection
                        && !self.seen[slot.0].insert(self.store, record)
                    {
                        return false;
                    }
                    self.set(*to, record);
                }
            }
        }
        true
    }

    fn backtrack(&mut self, base: usize) -> Option<usize> {
        while self.pending.len() > base {
            let pending = self.pending.last_mut()?;
            if let Some(edge) = pending.edges.next(self.store, pending.filter) {
                self.slots[pending.to.0] = Some(edge);
                return Some(pending.resume);
            }
            self.pending.pop();
        }
        None
    }
}
