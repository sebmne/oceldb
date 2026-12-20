//! [`directly_follows`], which discovers a [`DFG`] from a log.
//!
//! An object *takes part* in an event if at least one link connects them.
//! The events an object takes part in are ordered, so each participation
//! has at most one next one. Mapping every such step to (object type,
//! activity, next activity) and counting gives the edges.
//!
//! What an activity does with a type depends on whole events. It can't be
//! read off the edges, so [`Rows::involvement`] computes it from the log.

use rapidhash::RapidHashMap;

use crate::OCEL;
use crate::models::dfg::{EdgeRow, Ends, Steps};
use crate::models::involvement::Row;
use crate::models::{DFG, Involvement, Involvements};
use crate::store::{A, Key, O, Snapshot, T};

/// Discovers the object-centric directly-follows graph of a log.
///
/// Every object takes a step from each event it takes part in to its next
/// one. The steps of one object type from one activity to another form an
/// [edge](crate::models::Edge). The first and last event of each object are
/// its start and end, and each activity has its
/// [involvement](crate::models::Involvement) with each type.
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
/// use oceldb::discovery::directly_follows;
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
/// let dfg = directly_follows(&ocel);
/// let edges: Vec<_> = dfg
///     .edges()
///     .map(|e| format!("{}: {} → {}", e.otype(), e.source(), e.target()))
///     .collect();
/// assert_eq!(edges, ["order: place → ship", "item: place → pick", "item: pick → ship"]);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
pub fn directly_follows(ocel: &OCEL) -> DFG {
    let store = &ocel.store;
    let mut rows = Rows::default();
    for object in store.objects() {
        rows.trace(store, object);
    }
    for activity in store.activities() {
        rows.involvement(store, activity);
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
    // An object starts and ends where it takes part, so every pair has
    // its involvement.
    let mut pairs: Vec<_> = rows.pairs.into_iter().collect();
    pairs.sort_unstable_by_key(|((otype, activity), _)| (otype.pos(), activity.pos()));
    let ends = pairs.iter().map(|(_, counts)| counts.ends).collect();
    let involvements = involvements(
        store,
        pairs
            .into_iter()
            .map(|(pair, counts)| (pair, counts.involvement)),
    );
    DFG::new(involvements, edges.collect(), ends)
}

/// Discovers how each activity of a log involves each object type.
///
/// The same as the [involvements](crate::models::DFG::involvements) of
/// [`directly_follows`], without counting the steps. Use it to
/// [annotate](crate::models::ProcessTree::annotate) a tree that was not
/// mined from a graph.
///
/// # Performance
///
/// Reads every link once. The memory needed depends on the links of the
/// activity that has the most of them.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::involvement;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .event("e2", "remind", Timestamp::from_unix_micros(1))
///     .link("e1", "o1", None)
///     .build()?;
///
/// let involvements = involvement(&ocel);
/// assert_eq!(involvements.get("order", "place").unwrap().participations(), 1);
/// // No reminder has an order.
/// assert_eq!(involvements.get("order", "remind"), None);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
pub fn involvement(ocel: &OCEL) -> Involvements {
    let store = &ocel.store;
    let mut rows = Rows::default();
    for activity in store.activities() {
        rows.involvement(store, activity);
    }
    involvements(
        store,
        rows.pairs
            .into_iter()
            .map(|(pair, counts)| (pair, counts.involvement)),
    )
}

fn involvements(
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
    Involvements::new(otypes, activities, rows.collect())
}

/// The object type, the source and the target of an edge.
type Step = (Key<T>, Key<A>, Key<A>);

/// The graph while it is counted.
#[derive(Default)]
struct Rows {
    edges: RapidHashMap<Step, Steps>,
    pairs: RapidHashMap<(Key<T>, Key<A>), Counts>,
}

/// What the graph knows of an object type and an activity.
#[derive(Default)]
struct Counts {
    ends: Ends,
    involvement: Involvement,
}

impl Rows {
    /// Counts the steps of one object, its start and its end.
    fn trace(&mut self, store: &Snapshot, object: Key<O>) {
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

    /// Counts how the events of one activity involve each object type.
    fn involvement(&mut self, store: &Snapshot, activity: Key<A>) {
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
