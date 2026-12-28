//! Follows a route from one record until the answer is certain.

use rapidhash::RapidHashSet;

use super::read::time;
use super::trace::within;
use crate::engine::physical::{Goal, Match, Move, Route, TimeBound};
use crate::engine::records::Records;
use crate::engine::view::View;
use crate::expr::language::{End, Kind, Turn};
use crate::store::Row;

impl<'a> Match<'a> {
    pub(super) fn is_in_range(&self, count: usize) -> bool {
        let Goal::Count(min, max) = self.goal else {
            unreachable!("nothing else is counted")
        };
        (min..=max).contains(&count) == self.wanted
    }

    /// How many ends decide the answer, so that more do not matter.
    pub(super) fn enough(&self) -> usize {
        match self.goal {
            Goal::Any | Goal::Nearest(..) => 1,
            Goal::Count(min, usize::MAX) => min,
            Goal::Count(_, max) => max + 1,
        }
    }

    /// Whether it is true for the record at its depth.
    pub(super) fn holds(&self, env: &mut Vec<u32>, view: View<'a>) -> bool {
        let route = &self.route;
        let x = env[env.len() - 1 - self.depth];
        let answer = match &self.goal {
            Goal::Any => match route.memo.starts.get() {
                Some(starts) => starts.contains(x),
                None => Search::new(route, None, view).run(x, env) != 0,
            },
            Goal::Nearest(i, bound) => {
                let search = Search::new(route, Some((*i, bound)), view);
                let event = search.event(search.run(x, env));
                event.is_some_and(|event| {
                    let outer = time(&bound.outer, env, view);
                    let event = view.store.events.time.get(Row::at(event));
                    outer.is_some_and(|outer| bound.holds(event, outer))
                })
            }
            Goal::Count(..) => {
                let outer = env.clone();
                let load = |env: &mut Vec<u32>, _| env.extend(&outer);
                let counts = route.count(vec![(0, x)], &load, view, self.enough());
                return self.is_in_range(counts[0]);
            }
        };
        answer == self.wanted
    }
}

impl<'a> Route<'a> {
    /// The record that the route leads to from this one, if no move leads to
    /// more than one.
    pub(super) fn only(&self, x: u32, env: &mut Vec<u32>, view: View<'a>) -> Option<u32> {
        // The way from a pair to its second event, which is stored next to its
        // link in the trace.
        if let [Move::Turn(Turn::Next, trace), Move::To(End::Event)] = &self.moves[..] {
            return trace.next(x, env, view);
        }
        self.moves.iter().try_fold(x, |x, step| {
            let mut next = None;
            step.next(x, env, view, |y, _| {
                next = Some(y);
                true
            });
            next
        })
    }
}

/// Follows a route from one record.
pub(super) struct Search<'s, 'a> {
    route: &'s Route<'a>,
    /// The place in the route at which the first or last event is wanted.
    nearest: Option<(usize, &'s TimeBound<'a>)>,
    /// The records that count as an end of the route, or `None` for all.
    ends: Option<&'s Records>,
    view: View<'a>,
}

impl<'s, 'a> Search<'s, 'a> {
    fn new(
        route: &'s Route<'a>,
        nearest: Option<(usize, &'s TimeBound<'a>)>,
        view: View<'a>,
    ) -> Self {
        Self {
            route,
            nearest,
            ends: None,
            view,
        }
    }

    /// A search for a way to any of these records.
    pub(super) fn to(route: &'s Route<'a>, ends: &'s Records, view: View<'a>) -> Self {
        let ends = Some(ends);
        Self {
            ends,
            ..Self::new(route, None, view)
        }
    }

    /// Zero if the route from this record leads nowhere. Otherwise one, or
    /// the rank of the nearest event.
    pub(super) fn run(&self, x: u32, env: &mut Vec<u32>) -> u32 {
        self.from(0, x, env, &mut Seen::default())
    }

    /// Events that are nearer have a higher rank, from one on.
    fn rank(&self, event: u32, bound: &TimeBound<'_>) -> u32 {
        match bound.is_later {
            true => event + 1,
            false => self.view.count(Kind::Event) as u32 - event,
        }
    }

    /// The event with this rank, if it is not zero.
    fn event(&self, rank: u32) -> Option<u32> {
        let (_, bound) = self.nearest?;
        let before = rank.checked_sub(1)?;
        Some(match bound.is_later {
            true => before,
            false => self.view.count(Kind::Event) as u32 - rank,
        })
    }

    fn from(&self, i: usize, x: u32, env: &mut Vec<u32>, seen: &mut Seen) -> u32 {
        let rest = self.rest(i, x, env, seen);
        match self.nearest {
            Some((place, bound)) if place == i && rest != 0 => self.rank(x, bound),
            _ => rest,
        }
    }

    fn rest(&self, i: usize, x: u32, env: &mut Vec<u32>, seen: &mut Seen) -> u32 {
        let (Route { moves, memo, .. }, view) = (self.route, self.view);
        let Some(step) = moves.get(i) else {
            return self.ends.is_none_or(|ends| ends.contains(x)).into();
        };
        if let Move::Keep(condition) = step {
            return match condition.on(x, env, view) {
                true => self.from(i + 1, x, env, seen),
                false => 0,
            };
        }
        // The last move is quick to repeat, and a record that is only tested
        // once needs no memory.
        let is_last = i + 1 == moves.len();
        let is_shared = i >= memo.closed && !is_last && (i > 0 || env.len() > 1);
        if let (true, Some(ends), Move::Hop(from, _)) = (is_last, self.ends, step) {
            let links = view.groups(*from);
            return links
                .any_other(x, view.left(*from), |y| ends.contains(y))
                .into();
        }
        let memo = is_shared.then(|| &memo.found[i]);
        match memo {
            Some(memo) => {
                if let Some(found) = memo.get(x) {
                    return found;
                }
            }
            None if i > 0 && !is_last && !seen.insert((i as u32, x)) => return 0,
            None => {}
        }
        let needs_all = self.needs_all(i);
        let mut best = 0;
        step.next(x, env, view, |y, env| {
            best = best.max(self.from(i + 1, y, env, seen));
            best != 0 && !needs_all
        });
        if let Some(memo) = memo {
            memo.set(x, best, view.count(self.route.kind_before(i)));
        }
        best
    }

    /// Whether the first way that works at this move may not be the best one.
    fn needs_all(&self, i: usize) -> bool {
        let Some((place, bound)) = self.nearest.filter(|&(place, _)| i < place) else {
            return false;
        };
        // The events of a record are in the order of their time, so the first
        // one that fits is the earliest.
        let between = &self.route.moves[i + 1..place];
        bound.is_later || between.iter().any(|step| !matches!(step, Move::Keep(_)))
    }
}

/// Collects distinct ends of a route until there are enough.
pub(super) struct Collector<'s, 'a> {
    route: &'s Route<'a>,
    view: View<'a>,
    enough: usize,
    seen: Seen,
    pub(super) found: Vec<u32>,
}

impl<'s, 'a> Collector<'s, 'a> {
    pub(super) fn new(route: &'s Route<'a>, view: View<'a>, enough: usize) -> Self {
        Self {
            route,
            view,
            enough,
            seen: Seen::default(),
            found: Vec::new(),
        }
    }

    /// Goes on from a record at a move. Returns whether there are enough ends
    /// now.
    pub(super) fn search(&mut self, i: usize, x: u32, env: &mut Vec<u32>) -> bool {
        let (step, view) = (self.route.moves.get(i), self.view);
        if let Some(Move::Keep(condition)) = step {
            return condition.on(x, env, view) && self.search(i + 1, x, env);
        }
        if !self.seen.insert((i as u32, x)) {
            return false;
        }
        let Some(step) = step else {
            self.found.push(x);
            return self.found.len() >= self.enough;
        };
        let mut is_enough = false;
        step.next(x, env, view, |y, env| {
            is_enough = self.search(i + 1, y, env);
            is_enough
        });
        is_enough
    }
}

/// Records that a search has seen at a move, few or many.
#[derive(Default)]
struct Seen {
    few: Vec<(u32, u32)>,
    many: RapidHashSet<(u32, u32)>,
}

impl Seen {
    fn insert(&mut self, x: (u32, u32)) -> bool {
        // Reading a short list is faster than hashing.
        if self.few.len() < 24 {
            let is_new = !self.few.contains(&x);
            if is_new {
                self.few.push(x);
            }
            return is_new;
        }
        if self.many.is_empty() {
            self.many.extend(&self.few);
        }
        self.many.insert(x)
    }
}

impl<'a> Move<'a> {
    /// Visits the records after this move, some of them more than once,
    /// until `visit` returns true.
    #[inline]
    pub(super) fn next(
        &self,
        x: u32,
        env: &mut Vec<u32>,
        view: View<'a>,
        mut visit: impl FnMut(u32, &mut Vec<u32>) -> bool,
    ) {
        match self {
            Self::Out(end) => {
                let left = view.left(*end);
                let mut links = view.groups(*end).rows(x);
                links.any(|l| left.is_none_or(|left| left.contains(l)) && visit(l, env));
            }
            Self::To(end) => {
                visit(view.ends(*end)[x as usize], env);
            }
            Self::Hop(from, bounds) => {
                let links = view.groups(*from);
                let places = within(bounds, links.places(x), env, view);
                match view.left(*from) {
                    None => links.others(places).iter().any(|&y| visit(y, env)),
                    Some(left) => links.others_left(places, left).any(|y| visit(y, env)),
                };
            }
            Self::Turn(turn, trace) => trace.turn(*turn, x, env, view, visit),
            Self::Nth(n, trace) => {
                trace.nth(*n, x, env, view).map(|event| visit(event, env));
            }
            Self::Last(trace) => {
                trace.last(x, env, view).map(|event| visit(event, env));
            }
            Self::Pairs(trace) => trace.pairs(x, env, view, visit),
            Self::Keep(_) => unreachable!("a condition leads nowhere"),
            Self::Repeat(route, max) => {
                let found = route.repeated(vec![x], *max, env, view);
                found.into_iter().any(|y| visit(y, env));
            }
        }
    }
}
