//! Scalar expressions and predicates over the roles visible at one step.

use std::collections::VecDeque;

use super::{Op, Role, Sort};
use crate::{DataType, Timestamp};

/// Built-in properties. Activity and object type refer to declaration names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine::query) enum Property {
    Id(Sort),
    Activity,
    OType,
    Time,
    Qualifier,
}

/// Filter variables carry slots. Named references are resolved in scope
/// when validating a traversal, including references inside relative paths.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::engine::query) enum RoleRef {
    Local(Role),
    Named(Box<str>, Sort),
}

/// A scalar read from a bound role or a literal owned by the plan.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::engine::query) enum Expr {
    Property(RoleRef, Property),
    Attribute(Box<Attribute>),
    String(String),
    Time(Timestamp),
    Integer(i64),
    Float(f64),
    Boolean(bool),
}

/// A bare name must be unambiguous even if Rust inferred its expected type.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::engine::query) struct Field {
    pub(in crate::engine::query) name: String,
    pub(in crate::engine::query) data_type: DataType,
    pub(in crate::engine::query) explicit: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::engine::query) enum Attribute {
    Event(RoleRef, Field),
    Object(RoleRef, Field, TimeSource<RoleRef>),
}

/// A history lookup always has a definite instant.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::engine::query) enum TimeSource<R> {
    Literal(Timestamp),
    Event(R),
}

/// Scalar comparison between operands of the same type.
/// Greater-than comparisons swap operands. Keeping `Le` preserves inclusive
/// bounds in a single comparison, including for partially ordered values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine::query) enum Comparison {
    Eq,
    Lt,
    Le,
}

/// Inclusive bounds on the number of distinct records at the end of a path.
/// usize::MAX is the largest possible count and acts as an open upper bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine::query) struct Cardinality {
    pub(in crate::engine::query) min: usize,
    pub(in crate::engine::query) max: usize,
}

impl Cardinality {
    pub(in crate::engine::query) const EXISTS: Self = Self {
        min: 1,
        max: usize::MAX,
    };

    pub(in crate::engine::query) fn accepts(self, count: usize) -> bool {
        (self.min..=self.max).contains(&count)
    }

    /// Stop at the required minimum or the first count above a finite maximum.
    pub(in crate::engine::query) fn limit(self) -> usize {
        if self.max == usize::MAX {
            self.min
        } else {
            self.max + 1
        }
    }
}

/// A leaf in a boolean expression.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::engine::query) enum Test {
    Compare(Expr, Comparison, Expr),
    /// Literal IDs in the namespace of the referenced role.
    IdIn(RoleRef, Sort, Vec<String>),
    IsNull(Expr),
    Cardinality(Vec<Op>, Cardinality),
}

/// Prefix notation keeps boolean expressions flat during construction,
/// validation, cloning and drop. A binary operator records how many tests
/// its left operand contains, so the planner can jump to the right one.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::engine::query) enum Term {
    Test(Test),
    And(usize),
    Or(usize),
    Not,
}

/// Only nested subqueries recurse through the planner and the cursor.
pub(in crate::engine::query) const MAX_PATH_DEPTH: usize = 64;

#[derive(Clone, Debug, PartialEq)]
pub(in crate::engine::query) struct Predicate {
    terms: VecDeque<Term>,
    tests: usize,
    depth: usize,
}

impl Predicate {
    pub(in crate::engine::query) fn test(test: Test) -> Self {
        Self {
            terms: VecDeque::from([Term::Test(test)]),
            tests: 1,
            depth: 0,
        }
    }

    pub(in crate::engine::query) fn cardinality(ops: Vec<Op>, bounds: Cardinality) -> Self {
        let depth = super::path_depth(&ops);

        // Stop growing the recursive part while building. Even an invalid
        // traversal must be safe to clone and drop before execution.
        if depth > MAX_PATH_DEPTH {
            return Self {
                terms: VecDeque::new(),
                tests: 0,
                depth,
            };
        }
        Self {
            depth,
            ..Self::test(Test::Cardinality(ops, bounds))
        }
    }

    pub(in crate::engine::query) fn terms(&self) -> impl Iterator<Item = &Term> {
        self.terms.iter()
    }

    pub(in crate::engine::query) fn depth(&self) -> usize {
        self.depth
    }

    pub(in crate::engine::query) fn negate(mut self) -> Self {
        self.terms.push_front(Term::Not);
        self
    }

    pub(in crate::engine::query) fn combine(
        mut self,
        op: fn(usize) -> Term,
        mut rhs: Self,
    ) -> Self {
        // Grow the longer sequence in place for both left and right folds.
        if self.terms.len() >= rhs.terms.len() {
            self.terms.append(&mut rhs.terms);
        } else {
            for term in self.terms.drain(..).rev() {
                rhs.terms.push_front(term);
            }
            self.terms = rhs.terms;
        }
        self.terms.push_front(op(self.tests));
        self.tests += rhs.tests;
        self.depth = self.depth.max(rhs.depth);
        self
    }
}
