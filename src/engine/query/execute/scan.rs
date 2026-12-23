//! Open fresh root iterators for one run of a prepared scan.

use std::sync::Arc;

use super::Record;
use crate::query::physical::{RootScan, Source, TimeBound};
use crate::store::{E, Key, Keys, Snapshot};

impl RootScan {
    pub(super) fn open<'a>(
        &self,
        store: &'a Snapshot,
    ) -> Box<dyn Iterator<Item = Record> + Send + 'a> {
        match &self.source {
            Source::Empty => Box::new(std::iter::empty()),
            Source::Event(key) => self.candidates(store, key.map(Record::Event).into_iter()),
            Source::Object(key) => self.candidates(store, key.map(Record::Object).into_iter()),
            Source::EventKeys(keys) => self.candidates(store, selected(keys).map(Record::Event)),
            Source::ObjectKeys(keys) => self.candidates(store, selected(keys).map(Record::Object)),
            Source::Events { activity, bounds } => {
                let events = activity.map_or_else(|| store.events(), |a| store.events_of(a));
                let events = window(store, events, bounds);
                self.candidates(store, events.map(Record::Event))
            }
            Source::Objects(otype) => {
                let objects = otype.map_or_else(|| store.objects(), |t| store.objects_of(t));
                self.candidates(store, objects.map(Record::Object))
            }
        }
    }

    fn candidates<'a>(
        &self,
        store: &'a Snapshot,
        roots: impl Iterator<Item = Record> + Send + 'a,
    ) -> Box<dyn Iterator<Item = Record> + Send + 'a> {
        match self.edge_count {
            Some(count) => Box::new(roots.filter(move |r| r.matches_edges(store, count))),
            None => Box::new(roots),
        }
    }
}

/// A batch stream owns its plan, so its iterator cannot borrow the plan's keys.
fn selected<X>(keys: &Arc<[Key<X>]>) -> impl Iterator<Item = Key<X>> + use<X> {
    let keys = Arc::clone(keys);
    (0..keys.len()).map(move |i| keys[i])
}

/// Both event scans and activity fibres are time ordered. Split before
/// or after ties without adjusting a timestamp at either i64 extreme.
fn window<'a>(store: &Snapshot, mut events: Keys<'a, E>, bounds: &[TimeBound]) -> Keys<'a, E> {
    for bound in bounds {
        let before = |t| events.split_at_partition(|e| store.time(e) < t);
        let through = |t| events.split_at_partition(|e| store.time(e) <= t);
        events = match *bound {
            TimeBound::Before(t) => before(t).0,
            TimeBound::Through(t) => through(t).0,
            TimeBound::After(t) => through(t).1,
            TimeBound::From(t) => before(t).1,
            TimeBound::At(t) => {
                let (_, tail) = before(t);
                tail.split_at_partition(|e| store.time(e) <= t).0
            }
        };
    }
    events
}
