//! Relative paths start at a role already bound by the surrounding filter.

use super::{Condition, Var};
use crate::query::logical::expr::Predicate;
use crate::query::logical::{Op, Retention, Role, Step};

/// A path relative to the current match, ending at a role of type `S`.
///
/// Each step extends a possible match. Use [`exists`](Self::exists) to
/// test whether any extension survives all the steps and filters.
#[must_use = "finish the path with exists() to form a condition"]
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
    /// No role introduced by this path becomes part of the outer result.
    ///
    /// A traversal accepts up to 64 nested `exists()` calls. Independent
    /// branches and navigation steps within a path do not increase the
    /// nesting depth.
    pub fn exists(self) -> Condition<'s> {
        Condition::new(Predicate::exists(self.ops))
    }
}
