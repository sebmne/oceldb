//! [`OCDFG`], the object-centric directly-follows graph.
//!
//! An object *takes part* in an event if at least one link connects them.
//! The events an object takes part in are ordered, so each participation
//! has at most one next one. Mapping every such step to (object type,
//! activity, next activity) and counting gives the edges.
//!
//! What an activity does with a type depends on whole events. It can't be
//! read off the edges, so [`Rows::involvement`] computes it from the log.

use std::fmt::{self, Formatter};
use std::time::Duration;

use rapidhash::RapidHashMap;

use crate::store::{A, Key, O, Snapshot, T};
use crate::{Activity, OCEL, OType};

/// An object-centric directly-follows graph.
///
/// The nodes are activities. An [`Edge`] leads from one activity to the
/// next one of the same object, separately for each object type. A
/// [`Pair`] tells how an activity involves an object type, and where the
/// objects of that type start and end.
///
/// Several links between an event and an object count once. Events with
/// equal timestamps follow each other in the order of [`OCEL::events`].
///
/// Printing a graph shows its edges and its pairs as tables.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::OCDFG;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .event("e2", "pay", Timestamp::from_unix_micros(5))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .build()?;
///
/// let dfg = OCDFG::discover(&ocel);
/// let edge = dfg.edges().next().unwrap();
/// assert_eq!(edge.otype().name(), "order");
/// assert_eq!((edge.source().name(), edge.target().name()), ("place", "pay"));
/// assert_eq!(edge.count(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone)]
pub struct OCDFG {
    ocel: OCEL,
    /// Sorted by object type, source and target.
    edges: Vec<EdgeRow>,
    /// Sorted by object type and activity.
    pairs: Vec<PairRow>,
}

#[derive(Clone)]
struct EdgeRow {
    otype: Key<T>,
    source: Key<A>,
    target: Key<A>,
    steps: Steps,
}

/// The steps of one edge and the microseconds they took.
#[derive(Clone)]
struct Steps {
    count: u64,
    total: u128,
    min: u64,
    max: u64,
}

#[derive(Clone)]
struct PairRow {
    otype: Key<T>,
    activity: Key<A>,
    counts: Counts,
}

#[derive(Clone, Default)]
struct Counts {
    participations: u64,
    starts: u64,
    ends: u64,
    related: u64,
    convergent: u64,
    divergent: u64,
}

impl OCDFG {
    /// Discovers the graph of a log.
    ///
    /// Reads every link twice. The memory needed depends on the size of the
    /// graph and on the links of the activity that has the most of them.
    pub fn discover(ocel: &OCEL) -> Self {
        let store = &ocel.store;
        let mut rows = Rows::default();
        for object in store.objects() {
            rows.trace(store, object);
        }
        for activity in store.activities() {
            rows.involvement(store, activity);
        }

        let mut edges: Vec<_> = rows
            .edges
            .into_iter()
            .map(|((otype, source, target), steps)| EdgeRow {
                otype,
                source,
                target,
                steps,
            })
            .collect();
        edges.sort_unstable_by_key(|e| (e.otype.pos(), e.source.pos(), e.target.pos()));
        let mut pairs: Vec<_> = rows
            .pairs
            .into_iter()
            .map(|((otype, activity), counts)| PairRow {
                otype,
                activity,
                counts,
            })
            .collect();
        pairs.sort_unstable_by_key(|p| (p.otype.pos(), p.activity.pos()));
        Self {
            ocel: ocel.clone(),
            edges,
            pairs,
        }
    }

    /// The edges, sorted by object type, source and target in the order of
    /// [`OCEL::otypes`] and [`OCEL::activities`].
    pub fn edges(&self) -> impl ExactSizeIterator<Item = Edge<'_>> + Clone {
        let ocel = &self.ocel;
        self.edges.iter().map(move |row| Edge { ocel, row })
    }

    /// Each object type with each activity that involves it, sorted by
    /// object type and activity.
    pub fn pairs(&self) -> impl ExactSizeIterator<Item = Pair<'_>> + Clone {
        let ocel = &self.ocel;
        self.pairs.iter().map(move |row| Pair { ocel, row })
    }

    /// The graph without the edges that divergence can explain.
    ///
    /// Drops an edge if its object type is [divergent](Pair::divergent_events)
    /// for both of its activities. A forklift that weighs one container after
    /// the other does not repeat a step of one case, although its edge from
    /// `weigh` to `weigh` looks like a loop. The pairs stay as they are.
    ///
    /// Without its object types, this is the divergence-free graph that van
    /// Detten et al. mine object-centric process trees from
    /// ([ICPM 2024](https://doi.org/10.1109/ICPM63005.2024.10680659)).
    pub fn without_divergence(&self) -> Self {
        let diverges = |otype: Key<T>, activity: Key<A>| {
            let key = (otype.pos(), activity.pos());
            let found = self
                .pairs
                .binary_search_by_key(&key, |p| (p.otype.pos(), p.activity.pos()));
            found.is_ok_and(|i| self.pairs[i].counts.divergent > 0)
        };
        let edges = self.edges.iter();
        let edges = edges.filter(|e| !(diverges(e.otype, e.source) && diverges(e.otype, e.target)));
        Self {
            ocel: self.ocel.clone(),
            edges: edges.cloned().collect(),
            pairs: self.pairs.clone(),
        }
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
                None => self.pairs.entry((otype, activity)).or_default().starts += 1,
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

    /// Counts how the events of one activity involve each object type.
    fn involvement(&mut self, store: &Snapshot, activity: Key<A>) {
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
                counts.participations += events * typed.len() as u64;
                counts.related += events;
                if typed.len() > 1 {
                    counts.convergent += events;
                }
                let (all, most) = groups.entry(typed).or_default();
                *all += events;
                *most = events.max(*most);
            }
        }
        for (typed, (all, most)) in groups {
            let pair = (store.otype_of(typed[0]), activity);
            self.pairs.entry(pair).or_default().divergent += all - most;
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

/// The steps from one activity to the next, for the objects of one type.
#[derive(Clone, Copy)]
pub struct Edge<'a> {
    ocel: &'a OCEL,
    row: &'a EdgeRow,
}

impl<'a> Edge<'a> {
    /// The type of the objects that take these steps.
    pub fn otype(self) -> OType<'a> {
        otype(self.ocel, self.row.otype)
    }

    /// The activity that comes first.
    pub fn source(self) -> Activity<'a> {
        activity(self.ocel, self.row.source)
    }

    /// The activity that directly follows.
    pub fn target(self) -> Activity<'a> {
        activity(self.ocel, self.row.target)
    }

    /// How many steps there are, over all objects.
    ///
    /// Ten objects that go from one event to the next together take ten
    /// steps. An object that repeats the two activities takes several.
    pub fn count(self) -> u64 {
        self.row.steps.count
    }

    /// The mean time between the two events, rounded down to microseconds.
    pub fn mean_duration(self) -> Duration {
        let steps = &self.row.steps;
        // The mean is at most `max`, which is a `u64`.
        Duration::from_micros((steps.total / u128::from(steps.count)) as u64)
    }

    /// The shortest time between the two events.
    pub fn min_duration(self) -> Duration {
        Duration::from_micros(self.row.steps.min)
    }

    /// The longest time between the two events.
    pub fn max_duration(self) -> Duration {
        Duration::from_micros(self.row.steps.max)
    }
}

/// How the events of one activity involve the objects of one type.
///
/// An activity is called convergent, deficient or divergent for a type if
/// the count of that name is not zero. The counts tell how often that
/// happens, so that rare exceptions can be told apart.
///
/// The steps into an activity and its [`starts`](Self::starts) add up to
/// its [`participations`](Self::participations). So do the steps out of it
/// and its [`ends`](Self::ends). This does not hold for a graph
/// [without divergence](OCDFG::without_divergence), which lacks steps.
#[derive(Clone, Copy)]
pub struct Pair<'a> {
    ocel: &'a OCEL,
    row: &'a PairRow,
}

impl<'a> Pair<'a> {
    /// The object type.
    pub fn otype(self) -> OType<'a> {
        otype(self.ocel, self.row.otype)
    }

    /// The activity.
    pub fn activity(self) -> Activity<'a> {
        activity(self.ocel, self.row.activity)
    }

    /// How often an object of the type takes part in an event of the
    /// activity. Several objects in one event count separately.
    pub fn participations(self) -> u64 {
        self.row.counts.participations
    }

    /// How many objects of the type have their first event here.
    pub fn starts(self) -> u64 {
        self.row.counts.starts
    }

    /// How many objects of the type have their last event here.
    pub fn ends(self) -> u64 {
        self.row.counts.ends
    }

    /// The events of the activity with an object of the type, at least one.
    pub fn related_events(self) -> u64 {
        self.row.counts.related
    }

    /// The events with several objects of the type.
    pub fn convergent_events(self) -> u64 {
        self.row.counts.convergent
    }

    /// The events of the activity without an object of the type.
    pub fn deficient_events(self) -> u64 {
        self.activity().events().len() as u64 - self.row.counts.related
    }

    /// The events that make the type divergent for the activity.
    ///
    /// The type is divergent if two events have the same objects of the
    /// type, but not the same objects in total. This is the smallest number
    /// of events to leave out so that no such two events remain.
    ///
    /// For example, a forklift weighs a different container in each of 100
    /// events. Then 99 events are divergent for the type of the forklift and
    /// none for the type of the containers.
    pub fn divergent_events(self) -> u64 {
        self.row.counts.divergent
    }
}

fn otype(ocel: &OCEL, key: Key<T>) -> OType<'_> {
    OType { ocel, key }
}

fn activity(ocel: &OCEL, key: Key<A>) -> Activity<'_> {
    Activity { ocel, key }
}

impl fmt::Debug for OCDFG {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("OCDFG")
            .field("edges", &self.edges.len())
            .field("pairs", &self.pairs.len())
            .finish()
    }
}

impl fmt::Debug for Edge<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Edge")
            .field("otype", &self.otype().name())
            .field("source", &self.source().name())
            .field("target", &self.target().name())
            .field("count", &self.count())
            .finish()
    }
}

impl fmt::Debug for Pair<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pair")
            .field("otype", &self.otype().name())
            .field("activity", &self.activity().name())
            .field("participations", &self.participations())
            .finish()
    }
}
