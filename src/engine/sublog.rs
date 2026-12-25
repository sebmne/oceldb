//! A part of a log, see `docs/foundations.md#7-sublogs-and-filters`.

use super::Set;
use crate::expr::language::Kind;
use crate::store::{ObjectRow, Row, Store};

/// Some records of each kind. Both ends of every link and relation in it are
/// in it as well.
pub(crate) struct Sublog {
    pub(crate) events: Set,
    pub(crate) objects: Set,
    pub(crate) links: Set,
    pub(crate) relations: Set,
}

impl Sublog {
    pub(crate) fn whole(store: &Store) -> Self {
        Self {
            events: Set::full(store.events.id.len()),
            objects: Set::full(store.objects.id.len()),
            links: Set::full(store.links.event.as_slice().len()),
            relations: Set::full(store.relations.source.as_slice().len()),
        }
    }

    /// Only these records of one kind. Links and relations that lose an end
    /// disappear with it.
    pub(crate) fn within(mut self, kind: Kind, records: &Set, store: &Store) -> Self {
        let (links, relations) = (&store.links, &store.relations);
        match kind {
            Kind::Event => {
                self.events = self.events & records;
                let event = links.event.as_slice();
                self.links
                    .retain(|l| self.events.contains(event[l as usize].pos()));
            }
            Kind::Object => {
                self.objects = self.objects & records;
                let is_left = |object: ObjectRow| self.objects.contains(object.pos());
                let object = links.object.as_slice();
                self.links.retain(|l| is_left(object[l as usize]));
                let (source, target) = (relations.source.as_slice(), relations.target.as_slice());
                let relations = &mut self.relations;
                relations.retain(|r| is_left(source[r as usize]) && is_left(target[r as usize]));
            }
            Kind::Link => self.links = self.links & records,
            Kind::Relation => self.relations = self.relations & records,
            Kind::Pair => unreachable!("no rule selects pairs"),
        }
        self
    }

    /// Only events with a link, and objects with a link or a relation.
    pub(crate) fn connected(mut self, store: &Store) -> Self {
        self.events = Set::empty(self.events.size());
        self.objects = Set::empty(self.objects.size());
        let (links, relations) = (&store.links, &store.relations);
        for l in self.links.iter().map(Row::at) {
            self.events.insert(links.event.get(l).pos());
            self.objects.insert(links.object.get(l).pos());
        }
        for r in self.relations.iter().map(Row::at) {
            self.objects.insert(relations.source.get(r).pos());
            self.objects.insert(relations.target.get(r).pos());
        }
        self
    }
}
