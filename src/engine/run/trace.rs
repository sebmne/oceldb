//! Follows the trace of an object.

use std::ops::Range;
use std::rc::Rc;

use crate::engine::physical::{TimeBound, Trace};
use crate::engine::view::View;
use crate::expr::language::{End, Turn};
use crate::store::Row;

use super::read::time;

/// The part of these places of an object whose events are within all bounds.
/// Events are in the order of their time, so this does not look at each one.
pub(super) fn within(
    bounds: &[Rc<TimeBound<'_>>],
    mut places: Range<usize>,
    env: &[u32],
    view: View<'_>,
) -> Range<usize> {
    for bound in bounds {
        let Some(outer) = time(&bound.outer, env, view) else {
            return places.end..places.end;
        };
        let holds = |&event: &u32| bound.holds(view.store.events.time.get(Row::at(event)), outer);
        let events = view.groups(End::Object).others(places.clone());
        match bound.is_later {
            true => places.start += events.partition_point(|event| !holds(event)),
            false => places.end = places.start + events.partition_point(holds),
        }
    }
    places
}

/// The first link of each event, if all links of an event follow each other.
fn each_event(links: impl Iterator<Item = (u32, u32)>) -> impl Iterator<Item = (u32, u32)> {
    let mut last = None;
    links.filter(move |&(_, event)| last.replace(event) != Some(event))
}

impl<'a> Trace<'a> {
    /// Whether it consists of all events of an object.
    pub(super) fn is_whole(&self) -> bool {
        self.bounds.is_empty() && self.kept.is_empty()
    }

    /// The places of the links of an object that are within the bounds.
    fn places(&self, object: u32, env: &[u32], view: View<'a>) -> Range<usize> {
        within(
            &self.bounds,
            view.groups(End::Object).places(object),
            env,
            view,
        )
    }

    /// Whether an event within the bounds belongs to it.
    fn keeps(&self, event: u32, env: &mut Vec<u32>, view: View<'a>) -> bool {
        self.kept.iter().all(|kept| kept.on(event, env, view))
    }

    /// The event at this place, from zero on.
    pub(super) fn nth(
        &self,
        n: usize,
        object: u32,
        env: &mut Vec<u32>,
        view: View<'a>,
    ) -> Option<u32> {
        let links = view.links_at(self.places(object, env, view));
        let events = each_event(links).map(|(_, event)| event);
        events.filter(|&event| self.keeps(event, env, view)).nth(n)
    }

    pub(super) fn last(&self, object: u32, env: &mut Vec<u32>, view: View<'a>) -> Option<u32> {
        let links = view.links_at(self.places(object, env, view).rev());
        let mut events = each_event(links).map(|(_, event)| event);
        events.find(|&event| self.keeps(event, env, view))
    }

    /// Visits the first link of each event that is followed by another one,
    /// until `visit` returns true.
    pub(super) fn pairs(
        &self,
        object: u32,
        env: &mut Vec<u32>,
        view: View<'a>,
        mut visit: impl FnMut(u32, &mut Vec<u32>) -> bool,
    ) {
        let mut before = None;
        for (link, event) in each_event(view.links_at(self.places(object, env, view))) {
            if self.keeps(event, env, view)
                && let Some(before) = before.replace(link)
                && visit(before, env)
            {
                return;
            }
        }
    }

    /// Visits the links that a turn leads to, until `visit` returns true. An
    /// event that is not in the trace leads nowhere.
    pub(super) fn turn(
        &self,
        turn: Turn,
        link: u32,
        env: &mut Vec<u32>,
        view: View<'a>,
        visit: impl FnMut(u32, &mut Vec<u32>) -> bool,
    ) {
        let Some((earlier, later)) = self.around(link, env, view) else {
            return;
        };
        let is_near = matches!(turn, Turn::Next | Turn::Previous);
        match turn {
            Turn::Next | Turn::Later => {
                self.visit(view.links_at(later), is_near, env, view, visit);
            }
            Turn::Previous | Turn::Earlier => {
                self.visit(view.links_at(earlier.rev()), is_near, env, view, visit);
            }
        }
    }

    /// Visits the links to its events, or only those to the first one.
    #[inline]
    fn visit(
        &self,
        links: impl Iterator<Item = (u32, u32)>,
        is_near: bool,
        env: &mut Vec<u32>,
        view: View<'a>,
        mut visit: impl FnMut(u32, &mut Vec<u32>) -> bool,
    ) {
        let mut nearest = None;
        for (link, event) in links {
            if nearest.is_some_and(|nearest| nearest != event) {
                return;
            }
            if self.keeps(event, env, view) {
                nearest = is_near.then_some(event);
                if visit(link, env) {
                    return;
                }
            }
        }
    }

    /// The event after the one of a link.
    pub(super) fn next(&self, link: u32, env: &mut Vec<u32>, view: View<'a>) -> Option<u32> {
        let (_, later) = self.around(link, env, view)?;
        let mut later = view.links_at(later).map(|(_, event)| event);
        later.find(|&event| self.keeps(event, env, view))
    }

    /// The places of the links before and after the event of this one, if the
    /// event is in the trace.
    fn around(
        &self,
        link: u32,
        env: &mut Vec<u32>,
        view: View<'a>,
    ) -> Option<(Range<usize>, Range<usize>)> {
        let (all, same) = view.siblings(link);
        let all = within(&self.bounds, all, env, view);
        let is_within = all.start <= same.start && same.end <= all.end;
        let event = view.ends(End::Event)[link as usize];
        (is_within && self.keeps(event, env, view))
            .then_some((all.start..same.start, same.end..all.end))
    }
}
