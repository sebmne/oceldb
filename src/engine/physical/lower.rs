//! From the logical plan to the physical one.

use std::cmp::Ordering;
use std::rc::Rc;

use super::{Check, Condition, Goal, Match, Move, Route, TimeBound, Trace};
use crate::engine::logical::{self, Chain, Comparison, Record, Side, Step, Test};
use crate::expr::language::{Connective, End, Kind, Property};

impl<'a> From<Chain<'a>> for Route<'a> {
    fn from(chain: Chain<'a>) -> Self {
        let start = chain.start;
        Self::new(start, windows(moves(chain)))
    }
}

/// One move for each step, or for two of them if they are a hop.
fn moves(chain: Chain<'_>) -> Vec<Move<'_>> {
    let mut moves = Vec::with_capacity(chain.steps.len());
    for step in chain.steps {
        let step = match step {
            Step::Out(end) => Move::Out(end),
            Step::To(end) => match moves.last() {
                Some(Move::Out(from)) if from.opposite() == end => {
                    let from = *from;
                    moves.pop();
                    Move::Hop(from, Vec::new())
                }
                _ => Move::To(end),
            },
            Step::Turn(turn, tests) => Move::Turn(turn, trace(tests)),
            Step::Nth(n, tests) => Move::Nth(n, trace(tests)),
            Step::Last(tests) => Move::Last(trace(tests)),
            Step::Pairs(tests) => Move::Pairs(trace(tests)),
            Step::Keep(test) => Move::Keep(Rc::new(Condition::new(test, true))),
            Step::Repeat(chain, max) => Move::Repeat(Rc::new(chain.into()), max),
        };
        moves.push(step);
    }
    moves
}

/// Takes the conditions that only compare the time as bounds. They cut off both
/// ends of the trace.
fn trace(tests: logical::Trace<'_>) -> Rc<Trace<'_>> {
    let (mut bounds, mut kept) = (Vec::new(), Vec::new());
    for test in tests {
        let bound = match &test {
            Test::Compare(comparison) => TimeBound::new(comparison),
            _ => None,
        };
        match bound {
            Some(bound) => bounds.push(Rc::new(bound)),
            None => kept.push(Condition::new(test, true)),
        }
    }
    Rc::new(Trace { bounds, kept })
}

/// Compares times before the links are read. The events of an object are in
/// the order of their time, so this cuts off both ends of the group.
fn windows(moves: Vec<Move<'_>>) -> Vec<Move<'_>> {
    let mut narrowed: Vec<Move<'_>> = Vec::with_capacity(moves.len());
    for step in moves {
        if let Move::Keep(condition) = &step
            && let Some(bound) = &condition.bound
        {
            let mut before = narrowed.iter_mut().rev();
            let leads_here = before.find(|step| !matches!(step, Move::Keep(_)));
            if let Some(Move::Hop(End::Object, bounds)) = leads_here {
                bounds.push(bound.clone());
                continue;
            }
        }
        narrowed.push(step);
    }
    narrowed
}

/// If only a comparison of times reads a record before the route, the first
/// or last event decides. The rest of the route is then the same for all.
fn nearest<'a>(moves: &mut Vec<Move<'a>>) -> Option<Goal<'a>> {
    let mut open = (0..).zip(&*moves).filter(|(_, step)| step.reads() != 0);
    let (Some((i, Move::Keep(condition))), None) = (open.next(), open.next()) else {
        return None;
    };
    let bound = condition.bound.clone()?;
    moves.remove(i);
    Some(Goal::Nearest(i, bound))
}

impl<'a> Condition<'a> {
    /// A condition that is true if the test gives the answer that is asked
    /// for.
    fn new(test: Test<'a>, wanted: bool) -> Self {
        let reads = test.reads();
        let mut bound = None;
        let check = match test {
            Test::Not(test) => return Self::new(*test, !wanted),
            Test::Compare(comparison) => {
                if wanted && reads > 1 {
                    bound = TimeBound::new(&comparison).map(Rc::new);
                }
                Check::Compare(comparison, wanted)
            }
            Test::Any(record, fields, test) => {
                Check::Any(record, fields, Rc::new(Self::new(*test, wanted)), wanted)
            }
            Test::Count {
                depth,
                chain,
                min,
                max,
            } => count(depth, chain, min, max, wanted),
            // Whether there is a record with one of these names. This is a path,
            // which can be followed in both directions.
            Test::With(depth, mut chain, test)
                if matches!(
                    *test,
                    Test::Compare(Comparison::Is(0, _) | Comparison::Has(0, ..))
                ) =>
            {
                // An event that a trace does not have has no other name either.
                let mut steps = chain.steps.iter();
                let can_miss = steps.any(|step| matches!(step, Step::Nth(..) | Step::Last(_)));
                let (test, wanted) = match can_miss && !wanted {
                    true => (Test::Not(test), true),
                    false => (*test, wanted),
                };
                chain.steps.push(Step::Keep(test));
                count(depth, chain, 1, usize::MAX, wanted)
            }
            Test::With(depth, chain, test) => {
                Check::With(depth, chain.into(), Rc::new(Self::new(*test, wanted)))
            }
            Test::Combine(connective, parts) => {
                let parts = parts
                    .into_iter()
                    .map(|part| Rc::new(Self::new(part, wanted)));
                match (connective, wanted) {
                    (Connective::And, true) | (Connective::Or, false) => {
                        Check::All(parts.collect())
                    }
                    _ => Check::Either(parts.collect()),
                }
            }
        };
        Self {
            check,
            reads,
            bound,
        }
    }
}

fn count(depth: usize, chain: Chain<'_>, min: usize, max: usize, wanted: bool) -> Check<'_> {
    // At most a number of records is the opposite of at least one more.
    let (min, max, wanted) = match (min, max) {
        (0, usize::MAX) => return Check::Compare(Comparison::Always(true), wanted),
        (0, max) => (max + 1, usize::MAX, !wanted),
        range => (range.0, range.1, wanted),
    };
    let start = chain.start;
    let mut moves = moves(chain);
    let goal = match (min, max) {
        (1, usize::MAX) => nearest(&mut moves).unwrap_or(Goal::Any),
        _ => Goal::Count(min, max),
    };
    let route = Route::new(start, windows(moves));
    Check::Match(Match {
        depth,
        route,
        goal,
        wanted,
    })
}

impl<'a> TimeBound<'a> {
    /// The bound that a comparison sets for the event under test.
    fn new(comparison: &Comparison<'a>) -> Option<Self> {
        let (left, right, test): (_, _, fn(Ordering) -> bool) = match comparison {
            Comparison::Less(left, right) => (left, right, Ordering::is_lt),
            Comparison::LessOrEqual(left, right) => (left, right, Ordering::is_le),
            _ => return None,
        };
        let (outer, is_later, shift) = match (shift(left), shift(right)) {
            (Some(shift), None) => (right, false, shift),
            (None, Some(shift)) => (left, true, shift),
            _ => return None,
        };
        let outer = outer.outside()?;
        Some(Self {
            outer,
            is_later,
            shift,
            test,
        })
    }
}

/// By how much the time of the event under test is moved, if this is it.
fn shift(side: &Side<'_>) -> Option<i64> {
    match side {
        Side::Property(
            Record {
                depth: 0,
                end: None,
            },
            Kind::Event,
            Property::Time,
        ) => Some(0),
        Side::Shifted(time, by) if shift(time) == Some(0) => Some(*by),
        _ => None,
    }
}
