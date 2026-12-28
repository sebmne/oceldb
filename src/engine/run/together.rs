//! Follows a route for many records at once, as one set.

use std::rc::Rc;

use rapidhash::RapidHashMap;

use super::cost::{AHEAD, Flow, LITTLE, Probe, SPARSE};
use super::rows::BLOCK;
use super::search::Search;
use crate::engine::Set;
use crate::engine::logical::Comparison;
use crate::engine::physical::{Check, Condition, Goal, Match, Move, Route, Trace};
use crate::engine::records::Records;
use crate::engine::view::View;
use crate::expr::language::{End, Kind, Turn};

impl<'a> Route<'a> {
    /// All records that the route leads to.
    pub(in crate::engine) fn ends(&self, view: View<'a>) -> Records {
        let mut records = view.all(self.start);
        let mut i = 0;
        while let Some(step) = self.moves.get(i) {
            if let Some(place) = self.shortcut(i, &records, view) {
                (records, i) = self.look_back(i, place, &records, view);
                continue;
            }
            records = match step {
                Move::Keep(condition) => condition.filter(records, view),
                Move::Repeat(route, max) => {
                    Records::few(route.repeated(records.to_vec(), *max, &[], view))
                }
                step => step.image(&records, view.count(self.kind_before(i + 1)), view),
            };
            i += 1;
        }
        records
    }

    /// The place from which it is best to look back to these records, unless
    /// it is better to follow the next move.
    fn shortcut(&self, i: usize, records: &Records, view: View<'a>) -> Option<usize> {
        let size = |place| view.count(self.kind_before(place));
        if records.len() <= size(i) / SPARSE {
            return None;
        }
        // What it takes to reach the next places, up to a repeated route or a
        // move that has no way back.
        let mut flows = vec![Flow::new(records.len())];
        for (place, step) in self.moves.iter().enumerate().skip(i).take(AHEAD) {
            let is_one_way = matches!(step, Move::Nth(..) | Move::Last(_) | Move::Pairs(_));
            if is_one_way || matches!(step, Move::Repeat(..)) {
                break;
            }
            flows.push(flows[place - i].then(step, size(place + 1), view));
        }
        // It can be best to go some moves forward first, and then to look
        // back to there.
        let (mut most, mut best) = (0.0, None);
        for (from, start) in (i..).zip(&flows) {
            let mut probe = Probe::new(start.records / size(from) as f64);
            for (place, end) in (i..).zip(&flows).skip(from - i + 1) {
                let step = &self.moves[place - 1];
                let before = probe;
                probe = before.behind(step, size(place), None, view);
                if matches!(step, Move::Keep(_)) {
                    continue;
                }
                let group = self.group_at(place);
                let starts = group.and_then(|next| next.size(view));
                let starts = starts.unwrap_or_else(|| size(place)) as f64;
                let search = before.behind(step, size(place), group, view);
                let saved = end.work - start.work - search.from(starts);
                if saved > most {
                    (most, best) = (saved, (from == i).then_some(place));
                }
            }
        }
        best
    }

    /// The condition at this place, which may leave a group of the log.
    fn group_at(&self, place: usize) -> Option<&Condition<'a>> {
        match self.moves.get(place) {
            Some(Move::Keep(condition)) => Some(condition),
            _ => None,
        }
    }

    /// The records at a later place that these lead to, and the place after
    /// them.
    fn look_back(
        &self,
        i: usize,
        place: usize,
        records: &Records,
        view: View<'a>,
    ) -> (Records, usize) {
        let back = self.back(i..place).expect("no record is before the route");
        let group = self.group_at(place).and_then(|next| next.group(view));
        let (ends, next) = match group {
            Some(group) => (group, place + 1),
            None => (view.all(back.start), place),
        };
        back.prepare(ends.len(), view);
        let search = Search::to(&back, records, view);
        let mut env = Vec::new();
        (ends.retain(|x| search.run(x, &mut env) != 0), next)
    }

    /// Gets ready to search from this many starts.
    pub(in crate::engine) fn prepare(&self, starts: usize, view: View<'a>) {
        let mut flow = Flow::new(starts);
        for (i, step) in self.moves.iter().enumerate() {
            match step {
                Move::Keep(condition) => condition.prepare(flow.records, view),
                Move::Turn(_, trace)
                | Move::Nth(_, trace)
                | Move::Last(trace)
                | Move::Pairs(trace) => trace.prepare(flow.records, view),
                Move::Repeat(route, _) => route.prepare(flow.records as usize, view),
                _ => {}
            }
            flow = flow.then(step, view.count(self.kind_before(i + 1)), view);
        }
    }
}

impl<'a> Trace<'a> {
    /// Gets ready to follow the traces of this many objects.
    fn prepare(&self, objects: f64, view: View<'a>) {
        let events = objects * view.groups(End::Object).average();
        self.kept.iter().for_each(|kept| kept.prepare(events, view));
    }
}

impl<'a> Condition<'a> {
    /// The records for which it is true. It reads no other record.
    fn filter(&self, records: Records, view: View<'a>) -> Records {
        self.prepare(records.len() as f64, view);
        match (&self.check, records) {
            (Check::Compare(..), records)
                if self.size(view).is_some_and(|size| size < records.len())
                    && let Some(group) = self.group(view) =>
            {
                group.retain(|x| records.contains(x))
            }
            (Check::All(parts), records) => parts
                .iter()
                .fold(records, |records, part| part.filter(records, view)),
            (Check::Either(parts), Records::Many(rest)) => either(parts, rest, view),
            (Check::Match(test), records) if let Some(starts) = test.route.memo.starts.get() => {
                match (starts, records) {
                    (starts, Records::All(_)) if test.wanted => starts.clone(),
                    (Records::Few(_), records) if test.wanted => {
                        starts.clone().retain(|x| records.contains(x))
                    }
                    (_, records) => records.retain(|x| starts.contains(x) == test.wanted),
                }
            }
            (
                Check::Match(
                    test @ Match {
                        depth: 0,
                        goal: Goal::Count(..),
                        ..
                    },
                ),
                records,
            ) => test.count(&records, view),
            (_, records) => {
                let mut env = Vec::new();
                records.retain(|x| self.on(x, &mut env, view))
            }
        }
    }

    /// Finds the starts of its routes all at once if this is less work than
    /// to search from this many records.
    fn prepare(&self, records: f64, view: View<'a>) {
        match &self.check {
            Check::Match(test) if test.route.memo.starts.get().is_none() => {
                let route = &test.route;
                let search = test.probe(view).from(records);
                let back = match test.goal {
                    Goal::Any if search > LITTLE => route.back(0..route.moves.len()),
                    _ => None,
                };
                match back {
                    Some(back) if back.work(view) < search => {
                        let _ = route.memo.starts.set(back.ends(view));
                    }
                    _ => route.prepare(records as usize, view),
                }
            }
            Check::With(_, route, test) => {
                route.prepare(records as usize, view);
                test.prepare(records, view);
            }
            Check::All(parts) | Check::Either(parts) => {
                parts.iter().for_each(|part| part.prepare(records, view));
            }
            Check::Compare(..) | Check::Any(..) | Check::Match(_) => {}
        }
    }

    /// The records that it leaves of all, if the log has a list of them.
    fn group(&self, view: View<'a>) -> Option<Records> {
        match &self.check {
            Check::Compare(Comparison::Is(0, ids), true) => Some(Records::Few(ids.clone())),
            Check::Compare(
                Comparison::Has(0, kind @ (Kind::Event | Kind::Object), codes),
                true,
            ) => {
                let group = codes.iter().flat_map(|&code| view.members(*kind, code));
                Some(Records::Many(Set::of(view.count(*kind), group)))
            }
            _ => None,
        }
    }
}

/// The records for which any part is true. Each part only sees those that no
/// part before it has kept.
fn either<'a>(parts: &[Rc<Condition<'a>>], mut rest: Set, view: View<'a>) -> Records {
    let size = rest.size();
    let mut found = Set::empty(size);
    for part in parts {
        let more = part
            .filter(Records::Many(rest.clone()), view)
            .into_set(size);
        found = found | &more;
        rest = rest & &!more;
    }
    Records::Many(found)
}

impl<'a> Match<'a> {
    /// The records with the right number of ends, a block at a time.
    fn count(&self, records: &Records, view: View<'a>) -> Records {
        let mut found = Vec::new();
        for block in records.to_vec().chunks(BLOCK) {
            let starts = (0..).zip(block.iter().copied()).collect();
            let load = |env: &mut Vec<u32>, row: u32| env.push(block[row as usize]);
            let counts = self.route.count(starts, &load, view, self.enough());
            let is_kept = |&(_, count): &(_, _)| self.is_in_range(count);
            found.extend(block.iter().zip(counts).filter(is_kept).map(|(&x, _)| x));
        }
        Records::Few(found)
    }
}

impl<'a> Move<'a> {
    /// The records that this move leads to, from a table of this size.
    fn image(&self, records: &Records, size: usize, view: View<'a>) -> Records {
        if records.len() <= size / SPARSE {
            let mut found = Vec::new();
            self.reach(records, view, |y| found.push(y));
            return Records::few(found);
        }
        let mut found = Set::empty(size);
        self.reach(records, view, |y| found.insert(y));
        Records::Many(found)
    }

    /// The same for a single record.
    fn visit(&self, x: u32, view: View<'a>, found: &mut impl FnMut(u32)) {
        self.next(x, &mut Vec::new(), view, |y, _| {
            found(y);
            false
        });
    }

    /// Visits the records that this move leads to, some more than once.
    fn reach(&self, records: &Records, view: View<'a>, mut found: impl FnMut(u32)) {
        match self {
            Self::Out(end) => {
                let (links, left) = (view.groups(*end), view.left(*end));
                let is_left = |l: &u32| left.is_none_or(|left| left.contains(*l));
                records.for_each(|x| links.rows(x).filter(is_left).for_each(&mut found));
            }
            Self::To(end) => {
                let ends = view.ends(*end);
                records.for_each(|l| found(ends[l as usize]));
            }
            Self::Hop(from, _) => {
                let (links, left) = (view.groups(*from), view.left(*from));
                records.for_each(|x| {
                    links.any_other(x, left, |y| {
                        found(y);
                        false
                    });
                });
            }
            // One link of an object leads to all that its other ones lead to.
            Self::Turn(turn @ (Turn::Later | Turn::Earlier), trace) if trace.is_whole() => {
                // Links are sorted by event.
                let widest = match turn {
                    Turn::Later => u32::min,
                    _ => u32::max,
                };
                let objects = view.ends(End::Object);
                let mut links = RapidHashMap::default();
                records.for_each(|x| {
                    let link = links.entry(objects[x as usize]).or_insert(x);
                    *link = widest(*link, x);
                });
                links
                    .into_values()
                    .for_each(|x| self.visit(x, view, &mut found));
            }
            step => records.for_each(|x| step.visit(x, view, &mut found)),
        }
    }
}
