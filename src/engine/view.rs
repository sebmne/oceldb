//! What a path can see of a log.
//!
//! The store has one type for the rows of each table. A path only knows at
//! run time which table it reads, so here all rows are plain numbers.

use std::ops::Range;

use bytemuck::cast_slice;

use super::logical::Member;
use super::records::Records;
use super::{Set, Sublog};
use crate::expr::language::{End, Kind, Turn};
use crate::store::{Row, Rows, Store};

/// A row of a table that is only known at run time.
impl Row for u32 {
    #[inline(always)]
    fn at(pos: u32) -> Self {
        pos
    }

    #[inline(always)]
    fn pos(self) -> u32 {
        self
    }
}

/// A log, or only a part of it.
#[derive(Clone, Copy)]
pub(super) struct View<'a> {
    pub(super) store: &'a Store,
    /// The part that a path can use, or `None` for all of it.
    pub(super) left: Option<&'a Sublog>,
}

impl<'a> View<'a> {
    /// The number of rows of the table for this kind of record.
    pub(super) fn count(self, kind: Kind) -> usize {
        match kind {
            Kind::Event => self.store.events.id.len(),
            Kind::Object => self.store.objects.id.len(),
            Kind::Link | Kind::Pair => self.store.links.event.as_slice().len(),
            Kind::Relation => self.store.relations.source.as_slice().len(),
        }
    }

    /// All records of a kind.
    pub(super) fn all(self, kind: Kind) -> Records {
        match self.left {
            None => Records::All(self.count(kind) as u32),
            Some(left) => Records::Many(match kind {
                Kind::Event => left.events.clone(),
                Kind::Object => left.objects.clone(),
                Kind::Link | Kind::Pair => left.links.clone(),
                Kind::Relation => left.relations.clone(),
            }),
        }
    }

    /// The links or relations with such an end that a path can use, or
    /// `None` for all of them.
    #[inline]
    pub(super) fn left(self, end: End) -> Option<&'a Set> {
        self.left.map(|left| match end {
            End::Event | End::Object => &left.links,
            End::Source | End::Target => &left.relations,
        })
    }

    /// The record at one end of every link or relation.
    #[inline]
    pub(super) fn ends(self, end: End) -> &'a [u32] {
        let (links, relations) = (&self.store.links, &self.store.relations);
        match end {
            End::Event => cast_slice(links.event.as_slice()),
            End::Object => cast_slice(links.object.as_slice()),
            End::Source => cast_slice(relations.source.as_slice()),
            End::Target => cast_slice(relations.target.as_slice()),
        }
    }

    /// The links or relations of every record at one end.
    #[inline]
    pub(super) fn groups(self, end: End) -> Groups<'a> {
        let (links, relations) = (&self.store.links, &self.store.relations);
        let (offsets, rows, others) = match end {
            End::Event => (
                cast_slice(links.by_event.offsets()),
                None,
                self.ends(End::Object),
            ),
            End::Object => (
                links.by_object.offsets(),
                Some(cast_slice(links.by_object.rows())),
                cast_slice(&links.event_by_object),
            ),
            End::Source => (
                cast_slice(relations.by_source.offsets()),
                None,
                self.ends(End::Target),
            ),
            End::Target => (
                relations.by_target.offsets(),
                Some(cast_slice(relations.by_target.rows())),
                cast_slice(&relations.source_by_target),
            ),
        };
        Groups {
            offsets,
            rows,
            others,
        }
    }

    /// The links of the same object at other events that a turn leads to.
    pub(super) fn beside(self, turn: Turn, link: u32) -> impl Iterator<Item = u32> {
        let (all, same) = self.siblings(link);
        let (mut places, is_back) = match turn {
            Turn::Next | Turn::Later => (same.end..all.end, false),
            Turn::Previous | Turn::Earlier => (all.start..same.start, true),
        };
        let is_near = matches!(turn, Turn::Next | Turn::Previous);
        let mut nearest = None;
        let places = std::iter::from_fn(move || match is_back {
            false => places.next(),
            true => places.next_back(),
        });
        self.links_at(places)
            .take_while(move |&(_, event)| !is_near || *nearest.get_or_insert(event) == event)
            .map(|(link, _)| link)
    }

    /// Whether the event of a link is at this place in the trace of its
    /// object.
    pub(super) fn is_nth(self, n: usize, link: u32) -> bool {
        let (all, same) = self.siblings(link);
        // Each event before it has at least one link.
        if same.start - all.start < n {
            return false;
        }
        let mut last = None;
        let before = self
            .links_at(all.start..same.start)
            .filter(|&(_, event)| last.replace(event) != Some(event));
        before.take(n + 1).count() == n
    }

    /// Whether a link stands for a pair: the first link between its object
    /// and its event, if the object has a next event.
    pub(super) fn begins_pair(self, link: u32) -> bool {
        let (_, same) = self.siblings(link);
        let first = self.links_at(same).next();
        first.is_some_and(|(first, _)| first == link)
            && self.beside(Turn::Next, link).next().is_some()
    }

    /// The record that belongs to a link, a relation or a pair. A link without
    /// a next event stands for no pair and has no second event.
    pub(super) fn member(self, member: Member, x: u32) -> Option<u32> {
        let (end, x) = match member {
            Member::End(end) => (end, x),
            Member::NextEvent => (End::Event, self.beside(Turn::Next, x).next()?),
        };
        Some(self.ends(end)[x as usize])
    }

    /// The places of all links of the same object, and of those among them at
    /// the same event.
    fn siblings(self, link: u32) -> (Range<usize>, Range<usize>) {
        let [event, object] = [End::Event, End::Object].map(|end| self.ends(end)[link as usize]);
        let links = self.groups(End::Object);
        let all = links.places(object);
        // The links of an object are sorted by event.
        let events = links.others(all.clone());
        let start = all.start + events.partition_point(|&e| e < event);
        let end = all.start + events.partition_point(|&e| e <= event);
        (all, start..end)
    }

    /// The links at these places among those of all objects, with their
    /// events, if a path can use them.
    fn links_at(self, places: impl Iterator<Item = usize>) -> impl Iterator<Item = (u32, u32)> {
        let (links, left) = (self.groups(End::Object), self.left(End::Object));
        places
            .map(move |place| links.at(place))
            .filter(move |&(link, _)| left.is_none_or(|left| left.contains(link)))
    }

    /// The objects of a type, which are next to each other.
    pub(super) fn objects(self, code: u32) -> Range<u32> {
        let objects = self.store.objects.by_otype.get(Row::at(code));
        objects.start.pos()..objects.end.pos()
    }

    /// The events of an activity or the objects of a type.
    pub(super) fn members(self, kind: Kind, code: u32) -> Rows<'a, u32> {
        match kind {
            Kind::Event => {
                let events = self.store.events.by_activity.get(Row::at(code));
                Rows::from(cast_slice::<_, u32>(events))
            }
            Kind::Object => Rows::from(self.objects(code)),
            _ => unreachable!("qualifiers have no list of their records"),
        }
    }
}

/// The links or relations of every record, one group after the other.
#[derive(Clone, Copy)]
pub(super) struct Groups<'a> {
    /// The places of each group.
    offsets: &'a [u32],
    /// The link or relation at each place, or `None` if it is the place.
    rows: Option<&'a [u32]>,
    /// The record at its other end.
    others: &'a [u32],
}

impl<'a> Groups<'a> {
    #[inline]
    pub(super) fn places(self, x: u32) -> Range<usize> {
        self.offsets[x as usize] as usize..self.offsets[x as usize + 1] as usize
    }

    /// The link or relation at a place, and the record at its other end.
    #[inline]
    fn at(self, place: usize) -> (u32, u32) {
        let row = self.rows.map_or(place as u32, |rows| rows[place]);
        (row, self.others[place])
    }

    /// The links or relations of a record.
    #[inline]
    pub(super) fn rows(self, x: u32) -> Rows<'a, u32> {
        let places = self.places(x);
        match self.rows {
            Some(rows) => Rows::from(&rows[places]),
            None => Rows::from(places.start as u32..places.end as u32),
        }
    }

    /// The records at the other ends of these places.
    #[inline]
    pub(super) fn others(self, places: Range<usize>) -> &'a [u32] {
        &self.others[places]
    }

    /// The same for the links or relations that are left.
    #[inline]
    pub(super) fn others_left(self, places: Range<usize>, left: &Set) -> impl Iterator<Item = u32> {
        let row = move |place| self.rows.map_or(place as u32, |rows| rows[place]);
        let places = places.filter(move |&place| left.contains(row(place)));
        places.map(move |place| self.others[place])
    }

    /// Whether the test is true for any record at the other end of the links
    /// or relations of `x` that are left.
    #[inline]
    pub(super) fn any_other(
        self,
        x: u32,
        left: Option<&Set>,
        mut test: impl FnMut(u32) -> bool,
    ) -> bool {
        let places = self.places(x);
        match left {
            None => self.others(places).iter().any(|&y| test(y)),
            Some(left) => self.others_left(places, left).any(test),
        }
    }

    /// The number of links or relations of all records in this range.
    pub(super) fn of_all(self, records: Range<u32>) -> usize {
        (self.offsets[records.end as usize] - self.offsets[records.start as usize]) as usize
    }

    /// The average size of a group.
    pub(super) fn average(self) -> f64 {
        let groups = self.offsets.len() - 1;
        self.others.len() as f64 / groups.max(1) as f64
    }
}
