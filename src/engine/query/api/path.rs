//! Relative paths start at a role already bound by the surrounding filter.

use super::{Condition, ObjectVar, Var};
use crate::query::logical::expr::{Cardinality, Predicate};
use crate::query::logical::{Op, Retention, Role, Step};
use std::cell::Cell;

/// A path relative to the current match, ending at a role of type `S`.
///
/// Return a path from `with` or `without` to check for presence or absence.
/// In `filter`, use [`exists`](Self::exists), [`exactly`](Self::exactly),
/// [`at_least`](Self::at_least) or [`at_most`](Self::at_most) to build
/// a [`Condition`] on the distinct final records per outer match.
#[must_use = "return the path from with or without, or test it in a filter"]
#[derive(Debug)]
pub struct Path<'s, S> {
    head: Var<'s, S>,
    ops: Vec<Op>,
}

impl<'s, S> Var<'s, S> {
    pub(super) fn navigate<T>(self, from: Role, step: Step, bind: fn(Role) -> T) -> Path<'s, T> {
        Path {
            head: self,
            ops: Vec::new(),
        }
        .navigate(from, step, bind)
    }
}

impl<'s, S> Path<'s, S> {
    pub(super) fn current(&self) -> &S {
        self.head.current()
    }

    pub(super) fn navigate<T>(
        mut self,
        from: Role,
        step: Step,
        bind: fn(Role) -> T,
    ) -> Path<'s, T> {
        let next = self.head.next;
        let to = Role(next.get());
        next.set(to.0 + 1);
        self.ops.push(Op::Navigate {
            from,
            step,
            to,
            retention: Retention::Extend,
        });
        Path {
            head: Var::new(bind(to), next),
            ops: self.ops,
        }
    }

    /// Restricts this path. The condition can refer to enclosing variables.
    pub fn filter(mut self, build: impl FnOnce(Var<'s, S>) -> Condition<'s>) -> Self
    where
        S: Copy,
    {
        self.ops.push(Op::Filter(build(self.head).predicate));
        self
    }

    /// Builds a condition that holds if this path has at least one match.
    /// Equivalent to `self.at_least(1)`.
    /// No role introduced by this path becomes part of the outer result.
    ///
    /// A traversal accepts up to 64 nested relative paths. Independent
    /// branches and navigation steps within a path do not increase the
    /// nesting depth.
    pub fn exists(self) -> Condition<'s> {
        self.at_least(1)
    }

    /// Requires at least `n` distinct final records. Zero always matches a valid path.
    pub fn at_least(self, n: usize) -> Condition<'s> {
        self.count(Cardinality {
            min: n,
            max: usize::MAX,
        })
    }

    /// Requires at most `n` distinct final records, including no matches.
    pub fn at_most(self, n: usize) -> Condition<'s> {
        self.count(Cardinality { min: 0, max: n })
    }

    /// Requires exactly `n` distinct final records. Parallel links or relations
    /// count separately. Their shared endpoint counts once.
    pub fn exactly(self, n: usize) -> Condition<'s> {
        self.count(Cardinality { min: n, max: n })
    }

    fn count(self, bounds: Cardinality) -> Condition<'s> {
        Condition::new(Predicate::cardinality(self.ops, bounds))
    }
}

// A fresh scope prevents a step from accidentally starting at an outer
// variable. A named binding from the main traversal remains available.
pub(super) fn reach(
    next: &Cell<usize>,
    max_depth: usize,
    step: impl for<'p> FnOnce(Var<'p, ObjectVar>) -> Path<'p, ObjectVar>,
) -> Step {
    let input = Role(next.get());
    next.set(input.0 + 1);
    let path = step(Var::new(ObjectVar(input), next));
    let end = path.current().0;
    Step::reach(input, path.ops, end, max_depth)
}

impl<'s> Var<'s, ObjectVar> {
    /// Starts a relative path to objects reachable in `1..=max_depth`
    /// repetitions of `step`. See [`Traversal::reachable`](super::Traversal::reachable).
    pub fn reachable(
        self,
        max_depth: usize,
        step: impl for<'p> FnOnce(Var<'p, ObjectVar>) -> Path<'p, ObjectVar>,
    ) -> Path<'s, ObjectVar> {
        let step = reach(self.next, max_depth, step);
        self.navigate(self.current().0, step, ObjectVar)
    }
}

impl Path<'_, ObjectVar> {
    /// Extends this path by `1..=max_depth` repetitions of an object path.
    /// See [`Traversal::reachable`](super::Traversal::reachable).
    pub fn reachable(
        self,
        max_depth: usize,
        step: impl for<'p> FnOnce(Var<'p, ObjectVar>) -> Path<'p, ObjectVar>,
    ) -> Self {
        let from = self.current().0;
        let step = reach(self.head.next, max_depth, step);
        self.navigate(from, step, ObjectVar)
    }
}
