//! [`DirectlyFollowsMiner`], which discovers a [`DFG`] from a log.
//!
//! An object *takes part* in an event if at least one link connects them.
//! The events an object takes part in are ordered, so each participation
//! has at most one next one. Mapping every such step to (object type,
//! activity, next activity) and counting gives the edges.
//!
//! Whether a type is divergent for an activity depends on all objects of its
//! events, so it is read from the events of each activity.

use rapidhash::RapidHashMap;

use crate::OCEL;
use crate::models::DFG;
use crate::models::dfg::{Counts, EdgeRow, PairRow, Steps};
use crate::store::{A, Key, O, Snapshot, T};

/// Discovers the object-centric directly-follows graph of a log.
///
/// Every object takes a step from each event it takes part in to its next
/// one. The steps of one object type from one activity to another form an
/// [edge](crate::models::Edge). The first and last event of each object are
/// its start and end, counted in the [pair](crate::models::Pair) of its type
/// and the activity.
///
/// Several links between an event and an object count once. Events with
/// equal timestamps follow each other in the order of [`OCEL::events`].
/// Objects without events and events without objects take no steps.
///
/// # Performance
///
/// Reads every link twice. The memory needed depends on the size of the
/// graph and on the links of the activity that has the most of them, not
/// on the size of the log.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::DirectlyFollowsMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("i1", "item")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .event("e2", "pick", Timestamp::from_unix_micros(1))
///     .event("e3", "ship", Timestamp::from_unix_micros(2))
///     .link("e1", "o1", None)
///     .link("e1", "i1", None)
///     .link("e2", "i1", None)
///     .link("e3", "o1", None)
///     .link("e3", "i1", None)
///     .build()?;
///
/// let dfg = DirectlyFollowsMiner::new().mine(&ocel);
/// let edges: Vec<_> = dfg
///     .edges()
///     .map(|e| format!("{}: {} → {}", e.otype(), e.source(), e.target()))
///     .collect();
/// assert_eq!(edges, ["order: place → ship", "item: place → pick", "item: pick → ship"]);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DirectlyFollowsMiner {}

impl Default for DirectlyFollowsMiner {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectlyFollowsMiner {
    /// Returns a miner with the default options.
    ///
    /// Equivalent to [`Self::default`]. The miner has no options yet.
    pub const fn new() -> Self {
        Self {}
    }

    /// Returns the directly-follows graph of `ocel`.
    pub fn mine(&self, ocel: &OCEL) -> DFG {
        let store = &ocel.store;
        let mut rows = Rows::default();
        for object in store.objects() {
            rows.trace(store, object);
        }
        for activity in store.activities() {
            rows.divergence(store, activity);
        }

        let edges = rows
            .edges
            .into_iter()
            .map(|((otype, source, target), steps)| EdgeRow {
                otype: otype.pos(),
                source: source.pos(),
                target: target.pos(),
                steps,
            });
        let pairs = rows
            .pairs
            .into_iter()
            .map(|((otype, activity), counts)| PairRow {
                otype: otype.pos(),
                activity: activity.pos(),
                counts,
            });
        let otypes = store.otypes().map(|t| store.otype_name(t).into()).collect();
        let activities = store
            .activities()
            .map(|a| store.activity_name(a).into())
            .collect();
        DFG::new(otypes, activities, edges.collect(), pairs.collect())
    }
}

/// The object type, the source and the target of an edge.
type Step = (Key<T>, Key<A>, Key<A>);

/// The graph while it is counted.
#[derive(Default)]
struct Rows {
    edges: RapidHashMap<Step, Steps>,
    pairs: RapidHashMap<(Key<T>, Key<A>), Counts>,
}

impl Rows {
    /// Counts the participations and steps of one object, its start and its
    /// end.
    fn trace(&mut self, store: &Snapshot, object: Key<O>) {
        let otype = store.otype_of(object);
        let mut last = None;
        for (_, event, _) in store.links_of_object(object) {
            // The links are sorted by event, so repeated ones are adjacent.
            if last.is_some_and(|(previous, _, _)| previous == event) {
                continue;
            }
            let (activity, time) = (store.activity_of(event), store.time(event));
            let counts = self.pairs.entry((otype, activity)).or_default();
            counts.participations += 1;
            match last {
                None => counts.starts += 1,
                Some((_, source, since)) => {
                    let steps = self.edges.entry((otype, source, activity));
                    steps.or_default().add(time.abs_diff(since));
                }
            }
            last = Some((event, activity, time));
        }
        if let Some((_, activity, _)) = last {
            self.pairs.entry((otype, activity)).or_default().ends += 1;
        }
    }

    /// Marks the object types that are divergent for one activity.
    fn divergence(&mut self, store: &Snapshot, activity: Key<A>) {
        // The objects of each event, sorted. As objects are sorted by type,
        // those of one type are a slice.
        let mut objects: Vec<Key<O>> = Vec::new();
        let mut ends = Vec::new();
        let mut set = Vec::new();
        for event in store.events_of(activity) {
            set.extend(store.links_of_event(event).map(|(_, _, object)| object));
            set.sort_unstable_by_key(|o| o.pos());
            set.dedup();
            objects.append(&mut set);
            ends.push(objects.len());
        }

        // All objects of the first event with these objects of one type.
        let mut first: RapidHashMap<&[Key<O>], &[Key<O>]> = RapidHashMap::default();
        let mut start = 0;
        for end in ends {
            let all = &objects[start..end];
            start = end;
            for typed in all.chunk_by(|a, b| store.otype_of(*a) == store.otype_of(*b)) {
                if *first.entry(typed).or_insert(all) != all {
                    let pair = (store.otype_of(typed[0]), activity);
                    self.pairs.entry(pair).or_default().divergent = true;
                }
            }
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
