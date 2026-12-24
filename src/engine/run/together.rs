//! Follows a route for many records at once, as one set.

use std::rc::Rc;

use super::rows::BLOCK;
use crate::engine::Set;
use crate::engine::logical::Comparison;
use crate::engine::physical::{Check, Condition, Goal, Match, Move, Route};
use crate::engine::records::Records;
use crate::engine::view::{Groups, View};
use crate::expr::language::{End, Kind};

/// Sets are only worth it if they hold more than one of this many records.
const SPARSE: usize = 256;

/// To follow a route back for all records costs about as much for each of
/// them as to search from an eighth of a record.
const BACK: usize = 8;

impl<'a> Route<'a> {
    /// All records that the route leads to from these.
    pub(in crate::engine) fn ends(&self, mut records: Records, view: View<'a>) -> Records {
        for (i, step) in self.moves.iter().enumerate() {
            records = match step {
                Move::Keep(condition) => condition.filter(records, view),
                Move::Repeat(route, max) => {
                    Records::few(route.repeated(records.to_vec(), *max, &[], view))
                }
                step => {
                    let size = view.count(self.kind_before(i + 1));
                    let next = match self.moves.get(i + 1) {
                        Some(Move::Keep(condition)) => Some(&**condition),
                        _ => None,
                    };
                    step.image(&records, size, next, view)
                }
            };
        }
        records
    }

    /// Gets ready to search from this many starts.
    pub(in crate::engine) fn prepare(&self, starts: usize, view: View<'a>) {
        let mut records = starts;
        for step in &self.moves {
            match step {
                Move::Keep(condition) => condition.prepare(records, view),
                Move::Repeat(route, _) => route.prepare(records, view),
                Move::Out(end) | Move::Hop(end, _) => {
                    records = records.saturating_mul(view.groups(*end).average());
                }
                Move::To(_) => {}
            }
        }
    }

    /// About how many records the first condition leaves.
    fn size(&self, view: View<'a>) -> usize {
        let first = match self.moves.first() {
            Some(Move::Keep(condition)) => condition.size(view),
            _ => None,
        };
        first.unwrap_or_else(|| view.count(self.start))
    }
}

impl<'a> Condition<'a> {
    /// The records for which it is true. It reads no other record.
    fn filter(&self, records: Records, view: View<'a>) -> Records {
        self.prepare(records.len(), view);
        match (&self.check, records) {
            (Check::Compare(Comparison::Is(0, ids), true), Records::All(_)) => {
                Records::Few(ids.clone())
            }
            (Check::Compare(..), Records::All(count)) if let Some(group) = self.group(view) => {
                Records::Many(Set::of(count as usize, group))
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
    /// to follow them from this many records.
    fn prepare(&self, records: usize, view: View<'a>) {
        match &self.check {
            Check::Match(test) if test.route.memo.starts.get().is_none() => {
                let back = match test.goal {
                    Goal::Any => test.route.reversed(),
                    _ => None,
                };
                match back {
                    Some(back) if back.size(view) <= records.saturating_mul(BACK) => {
                        let starts = back.ends(view.all(back.start), view);
                        let _ = test.route.memo.starts.set(starts);
                    }
                    _ => test.route.prepare(records, view),
                }
            }
            Check::All(parts) | Check::Either(parts) => {
                parts.iter().for_each(|part| part.prepare(records, view));
            }
            _ => {}
        }
    }

    /// The records that the log stores as groups, if it only asks for the
    /// activity or the object type.
    fn group(&self, view: View<'a>) -> Option<impl Iterator<Item = u32>> {
        match &self.check {
            Check::Compare(
                Comparison::Has(0, kind @ (Kind::Event | Kind::Object), codes),
                true,
            ) => Some(
                codes
                    .iter()
                    .flat_map(move |&code| view.members(*kind, code)),
            ),
            _ => None,
        }
    }

    /// About how many records it leaves of all, if this is known.
    fn size(&self, view: View<'a>) -> Option<usize> {
        match &self.check {
            Check::Compare(Comparison::Is(0, ids), true) => Some(ids.len()),
            Check::Compare(
                Comparison::Has(0, kind @ (Kind::Event | Kind::Object), codes),
                true,
            ) => Some(
                codes
                    .iter()
                    .map(|&code| view.members(*kind, code).len())
                    .sum(),
            ),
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
            let mut counts = vec![0; block.len()];
            self.route.follow(starts, &load, view, &mut |pairs| {
                pairs.iter().for_each(|&(row, _)| counts[row as usize] += 1);
            });
            let is_kept = |&(_, count): &(_, _)| self.is_in_range(count);
            found.extend(block.iter().zip(counts).filter(is_kept).map(|(&x, _)| x));
        }
        Records::Few(found)
    }
}

impl<'a> Move<'a> {
    /// The records that this move leads to, from a table of this size. If the
    /// next condition is known, only those that it keeps have to be found.
    fn image(
        &self,
        records: &Records,
        size: usize,
        next: Option<&Condition<'a>>,
        view: View<'a>,
    ) -> Records {
        if records.len() <= size / SPARSE {
            let (mut found, mut env) = (Vec::new(), Vec::new());
            records.for_each(|x| {
                self.next(x, &mut env, view, |y, _| {
                    found.push(y);
                    false
                });
            });
            return Records::few(found);
        }
        let mut found = Set::empty(size);
        match self {
            Self::Out(end) => {
                let links = view.groups(*end);
                records.for_each(|x| links.rows(x).for_each(|l| found.insert(l)));
                if let Some(left) = view.left(*end) {
                    found = found & left;
                }
            }
            Self::To(end) => {
                let ends = view.ends(*end);
                records.for_each(|l| found.insert(ends[l as usize]));
            }
            Self::Hop(from, _) => return hop(*from, records, size, next, view),
            Self::Keep(_) | Self::Repeat(..) => unreachable!("not a single move"),
        }
        Records::Many(found)
    }
}

/// The records at the other end of links or relations.
fn hop<'a>(
    from: End,
    records: &Records,
    size: usize,
    next: Option<&Condition<'a>>,
    view: View<'a>,
) -> Records {
    let (links, back, left) = (
        view.groups(from),
        view.groups(from.opposite()),
        view.left(from),
    );
    // Looking back from the other side can stop at the first record. It pays
    // off if fewer have to look.
    let is_reached = |y: u32| any_other(back, y, left, |x| records.contains(x));
    let forward = records.len() * links.average();
    let next = next.filter(|next| next.size(view).is_some_and(|size| size < forward));
    if let Some(group) = next.and_then(|next| next.group(view)) {
        return Records::Many(Set::of(size, group.filter(|&y| is_reached(y))));
    }
    if size < forward {
        return Records::Many(Set::such_that(size, is_reached));
    }
    let mut found = Set::empty(size);
    records.for_each(|x| {
        any_other(links, x, left, |y| {
            found.insert(y);
            false
        });
    });
    Records::Many(found)
}

/// Whether the test is true for any record at the other end of the links or
/// relations of `x` that are left.
#[inline]
fn any_other(
    links: Groups<'_>,
    x: u32,
    left: Option<&Set>,
    mut test: impl FnMut(u32) -> bool,
) -> bool {
    let places = links.places(x);
    match left {
        None => links.others(places).iter().any(|&y| test(y)),
        Some(left) => links.others_left(places, left).any(test),
    }
}
