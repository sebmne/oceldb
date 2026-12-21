//! How the events of each activity involve each object type.

use rapidhash::RapidHashMap;

use super::rows::Rows;
use crate::OCEL;
use crate::models::involvement::Row;
use crate::models::{Involvement, Involvements};
use crate::store::{A, Key, O, Snapshot, T};

/// The involvements of `ocel`, for [`Involvements::new`].
pub(crate) fn involvement(ocel: &OCEL) -> Involvements {
    let store = &ocel.store;
    let mut rows = Rows::default();
    for activity in store.activities() {
        rows.involvement(store, activity);
    }
    of(
        store,
        rows.pairs
            .into_iter()
            .map(|(pair, counts)| (pair, counts.involvement)),
    )
}

/// The involvements of the pairs, with the names of all types and
/// activities of `store`.
pub(super) fn of(
    store: &Snapshot,
    pairs: impl Iterator<Item = ((Key<T>, Key<A>), Involvement)>,
) -> Involvements {
    let rows = pairs.map(|((otype, activity), involvement)| Row {
        otype: otype.pos(),
        activity: activity.pos(),
        involvement,
    });
    let otypes = store.otypes().map(|t| store.otype_name(t).into()).collect();
    let activities = store
        .activities()
        .map(|a| store.activity_name(a).into())
        .collect();
    Involvements::from_rows(otypes, activities, rows.collect())
}

impl Rows {
    /// Counts how the events of one activity involve each object type.
    pub(super) fn involvement(&mut self, store: &Snapshot, activity: Key<A>) {
        // The objects of each event, sorted. As objects are sorted by type,
        // those of one type are a slice.
        let mut objects: Vec<Key<O>> = Vec::new();
        let mut ends = Vec::new();
        let mut set = Vec::new();
        let mut events = 0;
        for event in store.events_of(activity) {
            events += 1;
            set.extend(store.links_of_event(event).map(|(_, _, object)| object));
            set.sort_unstable_by_key(|o| o.pos());
            set.dedup();
            objects.append(&mut set);
            ends.push(objects.len());
        }

        // How many events have the same objects.
        let mut sets: RapidHashMap<&[Key<O>], u64> = RapidHashMap::default();
        let mut start = 0;
        for end in ends {
            *sets.entry(&objects[start..end]).or_default() += 1;
            start = end;
        }

        // The events with the same objects of one type, and how many of them
        // agree on all of their objects.
        let mut groups: RapidHashMap<&[Key<O>], (u64, u64)> = RapidHashMap::default();
        for (set, events) in sets {
            for typed in set.chunk_by(|a, b| store.otype_of(*a) == store.otype_of(*b)) {
                let pair = (store.otype_of(typed[0]), activity);
                let counts = self.pairs.entry(pair).or_default();
                counts.involvement.participations += events * typed.len() as u64;
                counts.involvement.related += events;
                if typed.len() > 1 {
                    counts.involvement.convergent += events;
                }
                let (all, most) = groups.entry(typed).or_default();
                *all += events;
                *most = events.max(*most);
            }
        }
        for (typed, (all, most)) in groups {
            let pair = (store.otype_of(typed[0]), activity);
            self.pairs.entry(pair).or_default().involvement.divergent += all - most;
        }
        for typed in store.otypes() {
            if let Some(counts) = self.pairs.get_mut(&(typed, activity)) {
                counts.involvement.deficient = events - counts.involvement.related;
            }
        }
    }
}
