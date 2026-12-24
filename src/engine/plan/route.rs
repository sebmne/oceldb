//! Decide how to follow a path.

use super::condition::{Check, TimeBound};
use super::context::Context;
use crate::engine::PlanError;
use crate::engine::path::{Connective, End, Kind, Step, Test};

/// A path whose conditions are resolved. It can be followed many times.
pub(crate) struct Route<'a> {
    pub(crate) start: Kind,
    pub(crate) end: Kind,
    pub(crate) moves: Vec<Move<'a>>,
}

pub(crate) enum Move<'a> {
    Preimage(End),
    Image(End),
    /// Only the records that pass the condition. It can be one that only
    /// compares the time with that of a record further out.
    Keep(Box<Check<'a>>, Option<TimeBound<'a>>),
    /// From objects to those of their links whose event is within all these
    /// bounds.
    LinksInTime(Vec<TimeBound<'a>>),
    Repeat(Route<'a>, usize),
}

impl<'a> Route<'a> {
    pub(super) fn new(
        start: Kind,
        steps: &'a [Step],
        context: &Context<'a>,
    ) -> Result<Self, PlanError> {
        Ok(Self::resolve(start, steps, context)?.narrow())
    }

    /// The path as it is written, except that conditions which only read
    /// their own record come first.
    pub(super) fn resolve(
        start: Kind,
        steps: &'a [Step],
        context: &Context<'a>,
    ) -> Result<Self, PlanError> {
        let mut end = start;
        let mut moves = Vec::new();
        for step in steps {
            end = step.end().unwrap_or(end);
            moves.push(match step {
                Step::Preimage(end) => {
                    moves.push(Move::Preimage(*end));
                    // Both ends of a link that is left are left as well.
                    let is_left = context.is_left(*end).map(Box::new);
                    moves.extend(is_left.map(|check| Move::Keep(check, None)));
                    continue;
                }
                Step::Image(end) => Move::Image(*end),
                Step::Keep(scope, test) => {
                    let inner = context.within(scope, end)?;
                    // Conditions that all have to be true are separate steps.
                    let parts = match &**test {
                        Test::Combine(Connective::And, parts) => parts,
                        test => std::slice::from_ref(test),
                    };
                    let mut open = Vec::new();
                    for part in parts {
                        let check = Box::new(inner.check(part)?);
                        match check.is_open() {
                            false => moves.push(Move::Keep(check, None)),
                            true => open.push(Move::Keep(check, context.time_bound(scope, part))),
                        }
                    }
                    moves.extend(open);
                    continue;
                }
                Step::Repeat(repeat) => {
                    let context = context.within(&repeat.start, Kind::Object)?;
                    if context.depth(&repeat.origin)? != 0 {
                        let reason = "a repeated step has to start at the record it receives";
                        return Err(PlanError::Invalid(reason.into()));
                    }
                    let path = &repeat.path;
                    let route = Self::new(path.start, &path.steps, &context)?;
                    Move::Repeat(route, repeat.max_depth)
                }
                Step::Bind(_) => unreachable!("a path is divided where it binds a record"),
            });
        }
        Ok(Self { start, end, moves })
    }

    /// Whether any condition reads a record further out. Then each start has
    /// to be followed on its own.
    pub(crate) fn is_open(&self) -> bool {
        self.moves.iter().any(Move::is_open)
    }

    /// The records further out that its conditions read. The start of the
    /// path is the first.
    pub(super) fn reads(&self) -> u64 {
        let reads = |step: &Move<'_>| match step {
            Move::Keep(check, _) => check.reads >> 1,
            Move::LinksInTime(bounds) => bounds.iter().fold(0, |all, b| all | b.outer.reads()),
            // Its own start comes first.
            Move::Repeat(route, _) => route.reads() >> 1,
            _ => 0,
        };
        self.moves.iter().fold(0, |all, step| all | reads(step))
    }

    /// Splits a path at its only condition on a record further out, if that
    /// compares the time of an event. The first part leads to the event.
    pub(super) fn split_at_time(mut self) -> Result<(Self, TimeBound<'a>, Self), Self> {
        let mut open = (0..).zip(&self.moves).filter(|(_, step)| step.is_open());
        let (Some((at, Move::Keep(_, Some(_)))), None) = (open.next(), open.next()) else {
            return Err(self);
        };
        let after = Self {
            start: Kind::Event,
            end: self.end,
            moves: self.moves.split_off(at + 1),
        };
        let Some(Move::Keep(_, Some(bound))) = self.moves.pop() else {
            unreachable!("the path was split after this step")
        };
        self.end = Kind::Event;
        Ok((self, bound, after))
    }

    /// Compares the times of events before the links that lead to them are
    /// read, wherever that is possible.
    ///
    /// Conditions can change places. So the comparison can follow at once after
    /// the step to the links, where it leaves a range of them.
    pub(super) fn narrow(mut self) -> Self {
        let mut moves = Vec::new();
        for step in self.moves {
            match step {
                Move::Keep(check, Some(bound)) => match links_before(&mut moves) {
                    Some(bounds) => bounds.push(bound),
                    None => moves.push(Move::Keep(check, Some(bound))),
                },
                step => moves.push(step),
            }
        }
        self.moves = moves;
        self
    }

    /// The path from its end to its start. Image and preimage swap places.
    pub(super) fn reverse(self) -> Self {
        let reverse = |step| match step {
            Move::Preimage(end) => Move::Image(end),
            Move::Image(end) => Move::Preimage(end),
            Move::Repeat(route, max) => Move::Repeat(route.reverse(), max),
            Move::Keep(..) => step,
            Move::LinksInTime(_) => unreachable!("an open path is only followed forwards"),
        };
        Self {
            start: self.end,
            end: self.start,
            moves: self.moves.into_iter().rev().map(reverse).collect(),
        }
    }
}

/// The bounds for the links that led from objects to the current events, if
/// these were the last steps.
fn links_before<'m, 'a>(moves: &'m mut [Move<'a>]) -> Option<&'m mut Vec<TimeBound<'a>>> {
    let is_step = |step: &&mut Move<'_>| !matches!(step, Move::Keep(..));
    let mut steps = moves.iter_mut().rev().filter(is_step);
    let (Move::Image(End::Event), links) = (steps.next()?, steps.next()?) else {
        return None;
    };
    if matches!(links, Move::Preimage(End::Object)) {
        *links = Move::LinksInTime(Vec::new());
    }
    match links {
        Move::LinksInTime(bounds) => Some(bounds),
        _ => None,
    }
}

impl Move<'_> {
    fn is_open(&self) -> bool {
        match self {
            Self::Keep(check, _) => check.is_open(),
            Self::LinksInTime(_) => true,
            Self::Repeat(route, _) => route.is_open(),
            _ => false,
        }
    }
}
