//! Resolve literal names and push local qualifier tests into their fibre.

use super::{Planner, ids, projection, reach};
use crate::query::QueryError;
use crate::query::logical::expr::{Cardinality, Comparison, Expr, Predicate, Property, Term, Test};
use crate::query::physical::{
    BoundPredicate, Decision, EdgeCount, EdgeFilter, Instruction, Target,
};

/// The outcome required of a subtree and where to continue in either case.
#[derive(Clone, Copy)]
struct Goal {
    expected: bool,
    pass: Target,
    fail: Target,
}

impl<'a> Planner<'a> {
    /// A filter only retains true results, so its top-level conjunctions
    /// are equivalent to successive filters. Keep AND under OR and NOT intact.
    pub(super) fn filter(
        &mut self,
        predicate: &'a Predicate,
        program: &mut Vec<Instruction<'a>>,
    ) -> Result<(), QueryError> {
        let mut terms = predicate.terms().peekable();
        while let Some(term) = terms.peek() {
            match term {
                Term::And(_) => {
                    terms.next();
                }
                Term::Test(test) => {
                    let test = self.bind(test)?;
                    Self::push_filter(test, program);
                    terms.next();
                }
                Term::Or(_) | Term::Not => {
                    let decisions = self.branch(&mut terms)?;
                    program.push(Instruction::Branch(decisions));
                }
            }
        }
        Ok(())
    }

    /// Consume one prefix expression. The right operand inherits its
    /// parent's exits. The left either decides the result immediately
    /// or continues at the first test of the right operand.
    fn branch(
        &mut self,
        terms: &mut impl Iterator<Item = &'a Term>,
    ) -> Result<Vec<Decision<'a>>, QueryError> {
        let mut decisions = Vec::new();
        let mut pending = vec![Goal {
            expected: true,
            pass: Target::Accept,
            fail: Target::Reject,
        }];
        while let Some(mut goal) = pending.pop() {
            let term = terms.next().expect("each operator has its operands");
            match term {
                Term::Test(test) => decisions.push(Decision {
                    test: self.bind(test)?,
                    expected: goal.expected,
                    pass: goal.pass,
                    fail: goal.fail,
                }),
                Term::Not => {
                    goal.expected = !goal.expected;
                    pending.push(goal);
                }
                Term::And(left) | Term::Or(left) => {
                    pending.push(goal);
                    let right = Target::Test(decisions.len() + left);
                    // AND needs both operands true. OR needs both false
                    // when negated. This is De Morgan's law with SQL nulls.
                    let need_both = matches!(term, Term::And(_)) == goal.expected;
                    if need_both {
                        goal.pass = right;
                    } else {
                        goal.fail = right;
                    }
                    pending.push(goal);
                }
            }
        }
        Ok(decisions)
    }

    fn push_filter(test: BoundPredicate<'a>, program: &mut Vec<Instruction<'a>>) {
        // Check a local qualifier while the fibre is open. An outer role
        // referenced from this path must keep its own binding.
        if let Some(Instruction::Incident { to, filter, .. }) = program.last_mut()
            && matches!(filter, EdgeFilter::Any)
        {
            match test {
                BoundPredicate::Qualifier(role, key) if role == *to => {
                    *filter = if key.is_some() {
                        EdgeFilter::Is(key)
                    } else {
                        EdgeFilter::Never
                    };
                    return;
                }
                BoundPredicate::Missing(role) if role == *to => {
                    *filter = EdgeFilter::Is(None);
                    return;
                }
                _ => {}
            }
        }
        program.push(Instruction::Filter(test));
    }

    fn bind(&mut self, predicate: &'a Test) -> Result<BoundPredicate<'a>, QueryError> {
        use Expr::{Property as Prop, String as Text};
        use Test::*;
        let store = self.store;
        Ok(match predicate {
            Compare(Text(left), Comparison::Eq, Text(right)) => {
                BoundPredicate::Constant(left == right)
            }
            IsNull(Expr::Attribute(attr)) => BoundPredicate::IsNull(self.attribute(attr)?),
            Compare(Prop(role, property), Comparison::Eq, Text(name))
            | Compare(Text(name), Comparison::Eq, Prop(role, property)) => {
                let role = self.symbols.resolve(role)?;
                match property {
                    Property::Activity => BoundPredicate::Activity(
                        role,
                        store
                            .activity(name)
                            .ok_or_else(|| QueryError::UnknownActivity(name.clone()))?,
                    ),
                    Property::OType => BoundPredicate::OType(
                        role,
                        store
                            .otype(name)
                            .ok_or_else(|| QueryError::UnknownOType(name.clone()))?,
                    ),
                    Property::Id(_) => BoundPredicate::Id(role, name),
                    Property::Qualifier => BoundPredicate::Qualifier(role, store.qualifier(name)),
                    Property::Time => unreachable!("validated text comparison"),
                }
            }
            Compare(a, op, b) => BoundPredicate::Compare(self.operand(a)?, *op, self.operand(b)?),
            IdIn(role, sort, names) => {
                let role = self.symbols.resolve(role)?;
                ids::bind(store, role, *sort, names)
            }
            IsNull(Prop(role, Property::Qualifier)) => {
                BoundPredicate::Missing(self.symbols.resolve(role)?)
            }
            IsNull(_) => BoundPredicate::Constant(false),
            Cardinality(ops, bounds) => {
                let mut test = BoundPredicate::cardinality(self.relative_path(ops)?, *bounds);
                match &mut test {
                    BoundPredicate::Exists { path, .. }
                    | BoundPredicate::Count { path, .. }
                    | BoundPredicate::CountDistinct { path, .. } => self.inline_steps(path),
                    _ => {}
                }
                test
            }
        })
    }
}

impl<'a> BoundPredicate<'a> {
    pub(super) fn cardinality(mut path: Vec<Instruction<'a>>, bounds: Cardinality) -> Self {
        // Compile even a vacuous path first so catalogue errors stay visible.
        let limit = bounds.limit();
        if limit == 0 {
            return Self::Constant(true);
        }
        if reach::is_empty(&path) {
            return Self::Constant(bounds.accepts(0));
        }
        // Both endpoints are total. Dropping the last lookup preserves
        // existence, but can change the number of distinct destinations.
        if limit == 1 && matches!(path.last(), Some(Instruction::Follow { .. })) {
            path.pop();
        }
        if let Some(test) = Self::edge_count(&path, bounds) {
            return test;
        }
        if limit == 1 {
            return Self::Exists {
                path,
                expected: bounds.min == 1,
            };
        }
        match projection::count_key(&path) {
            Some(key) => Self::CountDistinct { path, key, bounds },
            None => Self::Count { path, bounds },
        }
    }

    /// A single-hop witness can use the same fibre test as a direct
    /// occurrence count. Use the outer input instead of the step's local role.
    fn edge_count(path: &[Instruction<'_>], bounds: Cardinality) -> Option<Self> {
        use Instruction::{Follow, Incident, Reach};
        let (from, edge) = match path {
            [edge @ Incident { from, .. }] => (from, edge),
            [Reach { from, step, .. }] if bounds.limit() == 1 && step.max_depth == 1 => {
                let [edge, Follow { .. }] = step.body.as_slice() else {
                    return None;
                };
                (from, edge)
            }
            _ => return None,
        };
        let Incident {
            endpoint, filter, ..
        } = *edge
        else {
            return None;
        };
        Some(Self::EdgeCount(
            *from,
            EdgeCount {
                endpoint,
                filter,
                bounds,
            },
        ))
    }
}
