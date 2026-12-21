//! [`Rows`], the directly-follows graph while it is counted, and the
//! steps of each object.

use rapidhash::RapidHashMap;

use crate::models::Involvement;
use crate::models::dfg::{Ends, Steps};
use crate::store::{A, Key, O, Snapshot, T};

/// The object type, the source and the target of an edge.
type Step = (Key<T>, Key<A>, Key<A>);

/// The graph while it is counted.
#[derive(Default)]
pub(super) struct Rows {
    pub(super) edges: RapidHashMap<Step, Steps>,
    pub(super) pairs: RapidHashMap<(Key<T>, Key<A>), Counts>,
}

/// What the graph knows of an object type and an activity.
#[derive(Default)]
pub(super) struct Counts {
    pub(super) ends: Ends,
    pub(super) involvement: Involvement,
}

impl Rows {
    /// Counts the steps of one object, its start and its end.
    pub(super) fn trace(&mut self, store: &Snapshot, object: Key<O>) {
        let otype = store.otype_of(object);
        let mut last = None;
        for (_, event, _) in store.links_of_object(object) {
            // The links are sorted by event, so repeated ones are adjacent.
            if last.is_some_and(|(previous, _, _)| previous == event) {
                continue;
            }
            let (activity, time) = (store.activity_of(event), store.time(event));
            match last {
                None => self.pairs.entry((otype, activity)).or_default().ends.starts += 1,
                Some((_, source, since)) => {
                    let steps = self.edges.entry((otype, source, activity));
                    steps.or_default().add(time.abs_diff(since));
                }
            }
            last = Some((event, activity, time));
        }
        if let Some((_, activity, _)) = last {
            self.pairs.entry((otype, activity)).or_default().ends.ends += 1;
        }
    }
}

impl Default for Steps {
    fn default() -> Self {
        Self {
            count: 0,
            total: 0,
            min: u64::MAX,
            max: 0,
        }
    }
}

impl Steps {
    fn add(&mut self, micros: u64) {
        self.count += 1;
        self.total += u128::from(micros);
        self.min = self.min.min(micros);
        self.max = self.max.max(micros);
    }
}
