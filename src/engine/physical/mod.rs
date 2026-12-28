//! The physical plan: how to find what a logical plan asks for.
//!
//! | Logical | Physical |
//! |---|---|
//! | `Out` and then `To` | One [`Move::Hop`], because the other ends are stored next to each other |
//! | A comparison of the time of an event | [`TimeBound`], which cuts a group of events or looks at a single one |
//! | `Not` | Asks for the other answer, so that only comparisons know about it |
//! | At least one record | Stops at the first one, or follows the way [back](Route::back) once for all |
//! | The name of the record at the end of a path | At least one record there with this name |
//!
//! What depends on the number of records is decided while the plan runs, see
//! `run/`.

//   mod.rs     the plan
//   lower.rs   builds it from a logical plan

mod lower;

use std::cmp::Ordering;
use std::ops::Range;
use std::rc::Rc;

use super::logical::{Comparison, Declarations, Record, Side};
use super::run::Memo;
use crate::Timestamp;
use crate::expr::language::{End, Kind, Turn};
use crate::store::ObjectFieldRow;

/// The way from records of one kind to others.
pub(super) struct Route<'a> {
    pub(super) start: Kind,
    pub(super) end: Kind,
    pub(super) moves: Vec<Move<'a>>,
    /// What was found from single records already.
    pub(super) memo: Memo,
}

#[derive(Clone)]
pub(super) enum Move<'a> {
    /// From records to their links or relations.
    Out(End),
    /// From links or relations to the records at one end.
    To(End),
    /// From records at one end of links or relations to those at the other.
    /// Only events within all bounds are reached.
    Hop(End, Vec<Rc<TimeBound<'a>>>),
    /// From links to those of the same objects at other events of the trace.
    Turn(Turn, Rc<Trace<'a>>),
    /// From objects to the event at this place of their traces.
    Nth(usize, Rc<Trace<'a>>),
    /// From objects to the last event of their traces.
    Last(Rc<Trace<'a>>),
    /// From objects to the links that stand for the pairs of their traces.
    Pairs(Rc<Trace<'a>>),
    Keep(Rc<Condition<'a>>),
    /// 1 to a number of repetitions.
    Repeat(Rc<Route<'a>>, usize),
}

/// Which events of an object belong to its trace: those within all bounds for
/// which the conditions are true.
pub(super) struct Trace<'a> {
    pub(super) bounds: Vec<Rc<TimeBound<'a>>>,
    pub(super) kept: Vec<Condition<'a>>,
}

/// What has to be true of a record. An unknown answer counts as no.
pub(super) struct Condition<'a> {
    pub(super) check: Check<'a>,
    /// The records that it reads, with one bit for each depth.
    reads: u64,
    /// The same as a bound for the time of the event under test.
    bound: Option<Rc<TimeBound<'a>>>,
}

/// A `bool` is the answer that is asked for.
pub(super) enum Check<'a> {
    Compare(Comparison<'a>, bool),
    /// Whether the condition holds for any value of an attribute, or for all
    /// values if the answer has to be no.
    Any(
        Record,
        Declarations<ObjectFieldRow>,
        Rc<Condition<'a>>,
        bool,
    ),
    Match(Match<'a>),
    /// Whether the condition holds together with the only record that the route
    /// from the one at this depth leads to, if there is one.
    With(usize, Route<'a>, Rc<Condition<'a>>),
    All(Vec<Rc<Condition<'a>>>),
    Either(Vec<Rc<Condition<'a>>>),
}

/// Whether the route from the record at a depth leads to a number of records.
pub(super) struct Match<'a> {
    pub(super) depth: usize,
    pub(super) route: Route<'a>,
    pub(super) goal: Goal<'a>,
    pub(super) wanted: bool,
}

/// What a route has to lead to.
pub(super) enum Goal<'a> {
    Any,
    /// An event within the bound at this place of the route. If the first or
    /// the last event is not, no other one is.
    Nearest(usize, Rc<TimeBound<'a>>),
    /// A number of distinct records in this range.
    Count(usize, usize),
}

/// A comparison of the time of a tested event with one from further out.
pub(super) struct TimeBound<'a> {
    /// The other time, which does not depend on the event.
    pub(super) outer: Side<'a>,
    /// Whether the event has to be later. If any event is late enough, the
    /// last one is. Otherwise the first one decides.
    pub(super) is_later: bool,
    /// Added to the time of the event. It does not change their order.
    shift: i64,
    /// Compares the earlier time with the later one.
    test: fn(Ordering) -> bool,
}

impl TimeBound<'_> {
    /// Whether an event at this time is within the bound.
    #[inline]
    pub(super) fn holds(&self, event: Timestamp, outer: Timestamp) -> bool {
        let event = event.as_unix_micros().saturating_add(self.shift);
        let outer = outer.as_unix_micros();
        (self.test)(match self.is_later {
            true => outer.cmp(&event),
            false => event.cmp(&outer),
        })
    }
}

fn reads(bounds: &[Rc<TimeBound<'_>>]) -> u64 {
    bounds
        .iter()
        .fold(0, |all, bound| all | bound.outer.reads())
}

impl Trace<'_> {
    /// The records before the object that it reads.
    fn reads(&self) -> u64 {
        let kept = self.kept.iter().fold(0, |all, kept| all | kept.reads);
        reads(&self.bounds) | kept >> 1
    }
}

impl Condition<'_> {
    /// Whether it reads another record than the one under test.
    pub(super) fn is_open(&self) -> bool {
        self.reads > 1
    }
}

impl Move<'_> {
    /// The records before the start of the route that it reads.
    fn reads(&self) -> u64 {
        match self {
            Self::Out(_) | Self::To(_) => 0,
            Self::Turn(_, trace) | Self::Nth(_, trace) | Self::Last(trace) | Self::Pairs(trace) => {
                trace.reads()
            }
            Self::Hop(_, bounds) => reads(bounds),
            Self::Keep(condition) => condition.reads >> 1,
            Self::Repeat(route, _) => route.reads() >> 1,
        }
    }

    /// The kind of record that it leads to, unless it stays the same.
    fn end(&self) -> Option<Kind> {
        match self {
            Self::Out(end) => Some(end.edge()),
            Self::To(end) => Some(end.kind()),
            Self::Hop(from, _) => Some(from.opposite().kind()),
            Self::Turn(..) => Some(Kind::Link),
            Self::Nth(..) | Self::Last(_) => Some(Kind::Event),
            Self::Pairs(_) => Some(Kind::Pair),
            Self::Keep(_) => None,
            Self::Repeat(..) => Some(Kind::Object),
        }
    }
}

impl<'a> Route<'a> {
    fn new(start: Kind, moves: Vec<Move<'a>>) -> Self {
        let last_open = moves.iter().rposition(|step| step.reads() != 0);
        let memo = Memo::new(moves.len(), last_open.map_or(0, |last| last + 1));
        let end = moves.iter().rev().find_map(Move::end).unwrap_or(start);
        Self {
            start,
            end,
            moves,
            memo,
        }
    }

    fn reads(&self) -> u64 {
        self.moves.iter().fold(0, |all, step| all | step.reads())
    }

    /// The kind of record that a move starts from.
    pub(super) fn kind_before(&self, i: usize) -> Kind {
        let ends = self.moves[..i].iter().rev().find_map(Move::end);
        ends.unwrap_or(self.start)
    }

    /// The way back along these moves, which leads from an end to all of its
    /// starts. It only exists if none of them reads a record before the route.
    pub(super) fn back(&self, moves: Range<usize>) -> Option<Self> {
        let start = self.kind_before(moves.end);
        let back = self.moves[moves].iter().rev().map(|step| match step {
            step if step.reads() != 0 => None,
            Move::Out(end) => Some(Move::To(*end)),
            Move::To(end) => Some(Move::Out(*end)),
            Move::Hop(from, _) => Some(Move::Hop(from.opposite(), Vec::new())),
            Move::Turn(turn, trace) => Some(Move::Turn(turn.opposite(), trace.clone())),
            Move::Keep(condition) => Some(Move::Keep(condition.clone())),
            Move::Nth(..) | Move::Last(_) | Move::Pairs(_) => None,
            Move::Repeat(route, max) => Some(Move::Repeat(
                Rc::new(route.back(0..route.moves.len())?),
                *max,
            )),
        });
        Some(Self::new(start, back.collect::<Option<_>>()?))
    }
}
