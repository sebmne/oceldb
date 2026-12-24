//! A part of a log, `docs/foundations.md#7-sublogs-and-filters`.

use super::{E, L, Log, O, R, Set};

/// A subset of each kind of record. Both ends of every link and relation
/// in it are in it as well.
pub(crate) struct Sublog {
    pub(crate) events: Set<E>,
    pub(crate) objects: Set<O>,
    pub(crate) links: Set<L>,
    pub(crate) relations: Set<R>,
}

impl Sublog {
    /// The whole log.
    pub(crate) fn whole(log: &Log) -> Self {
        Self {
            events: log.events.all(),
            objects: log.objects.all(),
            links: log.links.all(),
            relations: log.relations.all(),
        }
    }

    /// Only these events, and the links that still have both ends.
    pub(crate) fn within_events(self, events: &Set<E>, log: &Log) -> Self {
        let events = self.events & events;
        let links = self.links & &log.event.preimage(&events);
        Self {
            events,
            links,
            ..self
        }
    }

    /// Only these objects, and the links and relations that still have both
    /// ends.
    pub(crate) fn within_objects(self, objects: &Set<O>, log: &Log) -> Self {
        let objects = self.objects & objects;
        let links = self.links & &log.object.preimage(&objects);
        let relations = self.relations & &log.source.preimage(&objects);
        let relations = relations & &log.target.preimage(&objects);
        Self {
            objects,
            links,
            relations,
            ..self
        }
    }

    pub(crate) fn within_links(self, links: &Set<L>) -> Self {
        let links = self.links & links;
        Self { links, ..self }
    }

    pub(crate) fn within_relations(self, relations: &Set<R>) -> Self {
        let relations = self.relations & relations;
        Self { relations, ..self }
    }

    /// Only events with a link, and objects with a link or a relation.
    pub(crate) fn connected(self, log: &Log) -> Self {
        let sources = log.source.image(&self.relations);
        let targets = log.target.image(&self.relations);
        Self {
            events: log.event.image(&self.links),
            objects: log.object.image(&self.links) | &sources | &targets,
            ..self
        }
    }
}
