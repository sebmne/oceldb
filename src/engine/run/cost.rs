//! Estimates the work of the ways to follow a route.
//!
//! Every decision that depends on the number of records is based on this
//! file. One unit of work is to look at one more record of a list. The
//! estimates only know the sizes of the tables and groups, not how the
//! records are spread, so they are good for choosing a way, and nothing else.

use std::rc::Rc;

use crate::engine::logical::Comparison;
use crate::engine::physical::{Check, Condition, Goal, Match, Move, Route};
use crate::engine::view::View;
use crate::expr::language::{End, Kind, Turn};

/// A set has one bit for each record of a table. It is only worth it if it
/// holds more than one of this many.
pub(super) const SPARSE: usize = 256;

/// How many moves are planned ahead. This also limits how deep a search back
/// from the end of a long route goes.
pub(super) const AHEAD: usize = 8;

/// It is not worth it to look for a better way than one with less work.
pub(super) const LITTLE: f64 = 100.0;

/// The unit of work.
const LOOK: f64 = 1.0;

/// To read the list of a record takes as long as to look at this many.
const LIST: f64 = 3.0;

/// To go on from a record that a search has found takes as long as to look at
/// this many. The search has to remember it.
const VISIT: f64 = 20.0;

/// To test a condition takes as long as to look at this many records.
const TEST: f64 = 3.0;

/// The share of the records for which a condition is true if nothing is
/// known about it.
const UNKNOWN: f64 = 0.5;

/// How much of a list a search reads beyond the expected hit, the less likely
/// a hit is. The averages do not know which records never occur together.
const IN_VAIN: f64 = 0.05;

/// How many times more records a repeated route reaches than a single one.
const REPEATED: f64 = 8.0;

/// Many records that go forward along a route as one set.
#[derive(Clone, Copy)]
pub(super) struct Flow {
    pub(super) records: f64,
    pub(super) work: f64,
}

/// A search from a single record, which stops at the first way that works.
#[derive(Clone, Copy)]
pub(super) struct Probe {
    pub(super) work: f64,
    /// How likely it is to find a way.
    chance: f64,
}

impl Flow {
    pub(super) fn new(records: usize) -> Self {
        let records = records as f64;
        Self { records, work: 0.0 }
    }

    /// Continues with a move to records of a table of this size.
    pub(super) fn then(self, step: &Move<'_>, size: usize, view: View<'_>) -> Self {
        let size = size as f64;
        if let Move::Keep(condition) = step {
            let test = condition.probe(size, view);
            let tested = test.from(self.records);
            // It is enough to read the members of a group.
            let group = condition.size(view).map_or(tested, |group| group as f64);
            return Self {
                records: self.records * test.chance,
                work: self.work + tested.min(group),
            };
        }
        let reached = self.records * step.fan(view);
        let set = size / SPARSE as f64;
        Self {
            records: reached.min(size),
            work: self.work + self.records + reached + set.min(reached),
        }
    }
}

impl Probe {
    /// A look at a record that has this chance to be the right one.
    pub(super) fn new(chance: f64) -> Self {
        Self { work: LOOK, chance }
    }

    fn test(chance: f64) -> Self {
        Self { work: TEST, chance }
    }

    /// The work for searches from this many records.
    pub(super) fn from(self, records: f64) -> f64 {
        records * self.work
    }

    /// The search that first follows a move to this many records, and goes
    /// on from each of them as before.
    fn after(self, fan: f64) -> Self {
        let first = fan.min(1.0 / self.chance);
        let tries = first + IN_VAIN * (1.0 - self.chance) * (fan - first);
        let visit = if self.work > LOOK { VISIT } else { 0.0 };
        Self {
            work: LIST + tries * (visit + self.work),
            chance: (fan * self.chance).min(1.0),
        }
    }

    /// The search that first tests a condition.
    fn if_kept(self, test: Self) -> Self {
        Self {
            work: test.work + test.chance * self.work,
            chance: test.chance * self.chance,
        }
    }

    /// The search that first follows a move with this many ends, in either
    /// direction, or tests its condition.
    fn with(self, step: &Move<'_>, fan: f64, size: usize, view: View<'_>) -> Self {
        match step {
            Move::Keep(condition) => self.if_kept(condition.probe(size as f64, view)),
            _ => self.after(fan),
        }
    }

    /// The search that first follows this move from a table of this size.
    fn before(self, step: &Move<'_>, size: usize, view: View<'_>) -> Self {
        self.with(step, step.fan(view), size, view)
    }

    /// The search that first follows this move back from a table of this size,
    /// or only from its records in a group.
    pub(super) fn behind(
        self,
        step: &Move<'_>,
        size: usize,
        group: Option<&Condition<'_>>,
        view: View<'_>,
    ) -> Self {
        let fan = group.and_then(|group| step.fan_back_from(group, view));
        self.with(step, fan.unwrap_or_else(|| step.fan_back(view)), size, view)
    }

    fn not(self) -> Self {
        Self {
            chance: 1.0 - self.chance,
            ..self
        }
    }
}

impl Move<'_> {
    /// The average number of records that it leads to.
    fn fan(&self, view: View<'_>) -> f64 {
        match self {
            Self::Out(end) | Self::Hop(end, _) => view.groups(*end).average(),
            Self::Pairs(_) => view.groups(End::Object).average(),
            Self::Turn(Turn::Later | Turn::Earlier, _) => view.groups(End::Object).average() / 2.0,
            Self::To(_) | Self::Turn(..) | Self::Nth(..) | Self::Last(_) | Self::Keep(_) => 1.0,
            Self::Repeat(route, _) => {
                REPEATED
                    * route
                        .moves
                        .iter()
                        .map(|step| step.fan(view))
                        .product::<f64>()
            }
        }
    }

    /// The average number of records that lead to one at its end.
    fn fan_back(&self, view: View<'_>) -> f64 {
        match self {
            Self::To(end) => view.groups(*end).average(),
            Self::Hop(from, _) => view.groups(from.opposite()).average(),
            Self::Turn(..) => self.fan(view),
            Self::Out(_) | Self::Nth(..) | Self::Last(_) | Self::Pairs(_) | Self::Keep(_) => 1.0,
            Self::Repeat(route, _) => {
                let fans = route.moves.iter().map(|step| step.fan_back(view));
                REPEATED * fans.product::<f64>()
            }
        }
    }

    /// The average number of records that lead to one of a group, if the log
    /// knows it.
    fn fan_back_from(&self, group: &Condition<'_>, view: View<'_>) -> Option<f64> {
        let links = match self {
            Self::To(end) => view.groups(*end),
            Self::Hop(from, _) => view.groups(from.opposite()),
            _ => return None,
        };
        let Check::Compare(Comparison::Has(0, Kind::Object, codes), true) = &group.check else {
            return None;
        };
        let all = codes.iter().map(|&code| view.objects(code));
        let (count, reached) = all.fold((0, 0), |(count, reached), objects| {
            (count + objects.len(), reached + links.of_all(objects))
        });
        (count > 0).then_some(reached as f64 / count as f64)
    }
}

impl Condition<'_> {
    /// The number of records that it leaves of all, if the log knows it.
    pub(super) fn size(&self, view: View<'_>) -> Option<usize> {
        let Check::Compare(comparison, true) = &self.check else {
            return None;
        };
        match comparison {
            Comparison::Is(0, ids) => Some(ids.len()),
            Comparison::Has(0, kind @ (Kind::Event | Kind::Object), codes) => Some(
                codes
                    .iter()
                    .map(|&code| view.members(*kind, code).len())
                    .sum(),
            ),
            _ => None,
        }
    }

    /// A test of one record from a table of this size.
    fn probe(&self, size: f64, view: View<'_>) -> Probe {
        if let Some(group) = self.size(view) {
            return Probe::test(group as f64 / size.max(1.0));
        }
        let parts = |parts: &[Rc<Self>]| -> Vec<Probe> {
            parts.iter().map(|part| part.probe(size, view)).collect()
        };
        match &self.check {
            Check::Compare(..) | Check::Any(..) => Probe::test(UNKNOWN),
            Check::Match(test) => test.probe(view),
            Check::With(.., test) => test.probe(size, view),
            Check::All(all) => parts(all)
                .into_iter()
                .rev()
                .fold(Probe::new(1.0), Probe::if_kept),
            Check::Either(any) => {
                let none = parts(any).into_iter().rev().map(Probe::not);
                none.fold(Probe::new(1.0), Probe::if_kept).not()
            }
        }
    }
}

impl Route<'_> {
    /// The work to follow it from all of its starts as one set.
    pub(super) fn work(&self, view: View<'_>) -> f64 {
        let start = Flow::new(view.count(self.start));
        let steps = self.moves.iter().enumerate();
        let end = steps.fold(start, |flow, (i, step)| {
            flow.then(step, view.count(self.kind_before(i + 1)), view)
        });
        end.work
    }
}

impl Match<'_> {
    pub(super) fn probe(&self, view: View<'_>) -> Probe {
        let route = &self.route;
        if let Some(starts) = route.memo.starts.get() {
            let all = view.count(route.start).max(1);
            let found = Probe::new(starts.len() as f64 / all as f64);
            return if self.wanted { found } else { found.not() };
        }
        let steps = route.moves.iter().enumerate().rev();
        let found = steps.fold(Probe::new(1.0), |probe, (i, step)| {
            probe.before(step, view.count(route.kind_before(i)), view)
        });
        match self.goal {
            Goal::Any if self.wanted => found,
            Goal::Any => found.not(),
            // The first way that works may not be enough.
            Goal::Nearest(..) | Goal::Count(..) => Probe {
                work: route
                    .moves
                    .iter()
                    .map(|step| step.fan(view))
                    .product::<f64>()
                    + found.work,
                chance: UNKNOWN,
            },
        }
    }
}
