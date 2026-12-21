//! [`DFG`], the object-centric directly-follows graph.
//!
//! A graph is plain data: it holds the names of its object types and
//! activities, not the log it was discovered from. It can outlive that log,
//! and graphs of two logs can be compared.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt::{self, Formatter};
use std::time::Duration;

/// An object-centric directly-follows graph.
///
/// The nodes are activities. An [`Edge`] leads from one activity to the
/// next one of the same object, separately for each object type. A
/// [`Pair`] tells how an activity involves an object type, and where the
/// objects of that type start and end.
///
/// A graph comes from [`DirectlyFollowsMiner`](crate::discovery::DirectlyFollowsMiner)
/// and from the filters below, so it always matches a log. Printing it shows
/// its edges and its pairs as tables.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::DirectlyFollowsMiner;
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
/// let dfg = DirectlyFollowsMiner::new().mine(&ocel);
/// let edge = dfg.edges().next().unwrap();
/// assert_eq!((edge.otype(), edge.source(), edge.target()), ("order", "place", "pay"));
/// assert_eq!(edge.count(), 1);
///
/// // The names lead back to the log.
/// let pay = ocel.activity(edge.target()).unwrap();
/// assert_eq!(pay.events().len(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct DFG {
    /// The names of all object types of the log, in its order.
    otypes: Vec<Box<str>>,
    /// The names of all activities of the log, in its order.
    activities: Vec<Box<str>>,
    /// Sorted by object type, source and target.
    edges: Vec<EdgeRow>,
    /// Sorted by object type and activity.
    pairs: Vec<PairRow>,
}

/// An edge. Object types and activities are positions in the names.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct EdgeRow {
    pub(crate) otype: u32,
    pub(crate) source: u32,
    pub(crate) target: u32,
    pub(crate) steps: Steps,
}

/// A pair. The object type and the activity are positions in the names.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PairRow {
    pub(crate) otype: u32,
    pub(crate) activity: u32,
    pub(crate) ends: Ends,
    pub(crate) involvement: Involvement,
}

/// The steps of one edge and the microseconds they took.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Steps {
    pub(crate) count: u64,
    pub(crate) total: u128,
    pub(crate) min: u64,
    pub(crate) max: u64,
}

/// How many objects of a type start and end at an activity.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Ends {
    pub(crate) starts: u64,
    pub(crate) ends: u64,
}

impl DFG {
    /// A graph of edges and pairs in any order, whose positions are in the
    /// names.
    pub(crate) fn new(
        otypes: Vec<Box<str>>,
        activities: Vec<Box<str>>,
        mut edges: Vec<EdgeRow>,
        mut pairs: Vec<PairRow>,
    ) -> Self {
        edges.sort_unstable_by_key(|e| (e.otype, e.source, e.target));
        pairs.sort_unstable_by_key(|p| (p.otype, p.activity));
        Self {
            otypes,
            activities,
            edges,
            pairs,
        }
    }

    /// The same graph with other edges.
    fn with_edges(&self, edges: Vec<EdgeRow>) -> Self {
        Self {
            otypes: self.otypes.clone(),
            activities: self.activities.clone(),
            edges,
            pairs: self.pairs.clone(),
        }
    }

    fn otype(&self, position: u32) -> &str {
        self.otypes.get(position as usize).map_or("", |name| name)
    }

    fn activity(&self, position: u32) -> &str {
        self.activities
            .get(position as usize)
            .map_or("", |name| name)
    }

    /// Returns the edges, sorted by object type, source and target in the
    /// order of [`OCEL::otypes`](crate::OCEL::otypes) and
    /// [`OCEL::activities`](crate::OCEL::activities).
    pub fn edges(&self) -> impl ExactSizeIterator<Item = Edge<'_>> + Clone {
        self.edges.iter().map(move |row| Edge { dfg: self, row })
    }

    /// Returns each object type with each activity that involves it,
    /// sorted like [`edges`](Self::edges).
    ///
    /// A pair has the starts and ends of the type at the activity, and how
    /// the activity involves the type. The filters keep the pairs, so they
    /// always describe the whole log.
    pub fn pairs(&self) -> impl ExactSizeIterator<Item = Pair<'_>> + Clone {
        (0..self.pairs.len()).map(move |index| Pair { dfg: self, index })
    }

    /// Returns the graph without the edges that divergence can explain.
    ///
    /// Drops an edge if its object type is [divergent](Involvement::divergent_events)
    /// for both of its activities. A forklift that weighs one container after
    /// the other does not repeat a step of one case, although its edge from
    /// `weigh` to `weigh` looks like a loop. The pairs stay as they are.
    ///
    /// Without its object types, this is the divergence-free graph that van
    /// Detten et al. mine object-centric process trees from
    /// ([ICPM 2024](https://doi.org/10.1109/ICPM63005.2024.10680659)).
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::DirectlyFollowsMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // A forklift weighs two containers. Each container is then stocked.
    /// let mut builder = OCEL::builder().object("f1", "forklift");
    /// for (i, c) in ["c1", "c2"].into_iter().enumerate() {
    ///     let (weigh, stock) = (format!("w{i}"), format!("s{i}"));
    ///     builder = builder
    ///         .object(c, "container")
    ///         .event(&weigh, "weigh", Timestamp::from_unix_micros(2 * i as i64))
    ///         .event(&stock, "stock", Timestamp::from_unix_micros(2 * i as i64 + 1))
    ///         .link(&weigh, "f1", None)
    ///         .link(&weigh, c, None)
    ///         .link(&stock, c, None);
    /// }
    /// let dfg = DirectlyFollowsMiner::new().mine(&builder.build()?);
    /// let edges = |dfg: &oceldb::models::DFG| {
    ///     dfg.edges()
    ///         .map(|e| format!("{}: {} → {}", e.otype(), e.source(), e.target()))
    ///         .collect::<Vec<_>>()
    /// };
    ///
    /// assert_eq!(edges(&dfg), ["forklift: weigh → weigh", "container: weigh → stock"]);
    /// assert_eq!(edges(&dfg.without_divergence()), ["container: weigh → stock"]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn without_divergence(&self) -> Self {
        let diverges = |otype: u32, activity: u32| {
            let key = (otype, activity);
            let rows = &self.pairs;
            let found = rows.binary_search_by_key(&key, |r| (r.otype, r.activity));
            found.is_ok_and(|i| rows[i].involvement.is_divergent())
        };
        let edges = self.edges.iter();
        let edges = edges.filter(|e| !(diverges(e.otype, e.source) && diverges(e.otype, e.target)));
        self.with_edges(edges.cloned().collect())
    }

    /// Returns the graph without edges that are rare for their object type.
    ///
    /// Keeps an edge if its count is at least `ratio` times the highest count
    /// of an edge with the same source and object type. A `ratio` of 0 keeps
    /// all edges, 1 only the most frequent ones. Rare object types are thus
    /// not filtered more than frequent ones.
    ///
    /// No activity gets lost: for every object type, the strongest path from
    /// the start to each activity and from there to the end also stays. The
    /// strength of a path is its lowest count, including the
    /// [`starts`](Pair::starts) or [`ends`](Pair::ends) it begins or finishes
    /// with. The pairs stay as they are.
    ///
    /// A `ratio` above 1 keeps only these paths. A `ratio` that is not a
    /// number keeps no edge beyond them.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::DirectlyFollowsMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // Nine orders are paid after they are placed, one is cancelled.
    /// let mut builder = OCEL::builder();
    /// for i in 0..10 {
    ///     let (order, first, then) = (format!("o{i}"), format!("p{i}"), format!("n{i}"));
    ///     let next = if i == 0 { "cancel" } else { "pay" };
    ///     builder = builder
    ///         .object(&order, "order")
    ///         .event(&first, "place", Timestamp::from_unix_micros(2 * i))
    ///         .event(&then, next, Timestamp::from_unix_micros(2 * i + 1))
    ///         .link(&first, &order, None)
    ///         .link(&then, &order, None);
    /// }
    /// let dfg = DirectlyFollowsMiner::new().mine(&builder.build()?);
    /// assert_eq!(dfg.edges().len(), 2);
    ///
    /// // place → cancel is taken a ninth as often as place → pay, but it is
    /// // the only way to cancel, so it stays.
    /// let frequent = dfg.without_rare_edges(0.5);
    /// assert_eq!(frequent.edges().len(), 2);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn without_rare_edges(&self, ratio: f64) -> Self {
        let mut edges = Vec::new();
        for of_type in self.edges.chunk_by(|a, b| a.otype == b.otype) {
            let keep = self.frequent(of_type, ratio);
            let kept = of_type.iter().zip(keep).filter(|(_, keep)| *keep);
            edges.extend(kept.map(|(edge, _)| edge.clone()));
        }
        self.with_edges(edges)
    }

    /// Whether to keep each of the edges, which are all those of one type.
    fn frequent(&self, edges: &[EdgeRow], ratio: f64) -> Vec<bool> {
        let otype = edges[0].otype;
        let start = self.pairs.partition_point(|r| r.otype < otype);
        let end = self.pairs.partition_point(|r| r.otype <= otype);
        let pairs = &self.pairs[start..end];
        // Both ends of an edge have a pair, at the position of the activity.
        let node = |a: u32| pairs.partition_point(|r| r.activity < a);
        let arcs: Vec<_> = edges
            .iter()
            .map(|e| (node(e.source), node(e.target), e.steps.count))
            .collect();

        let mut highest = vec![0; pairs.len()];
        for &(source, _, count) in &arcs {
            highest[source] = count.max(highest[source]);
        }
        let mut keep: Vec<_> = arcs
            .iter()
            .map(|&(source, _, count)| count as f64 >= ratio * highest[source] as f64)
            .collect();

        let starts: Vec<_> = pairs.iter().map(|p| p.ends.starts).collect();
        let ends: Vec<_> = pairs.iter().map(|p| p.ends.ends).collect();
        // A path to the end is one from the end with all arcs turned around.
        let turned: Vec<_> = arcs.iter().map(|&(from, to, n)| (to, from, n)).collect();
        for i in strongest(&starts, &arcs) {
            keep[i] = true;
        }
        for i in strongest(&ends, &turned) {
            keep[i] = true;
        }
        keep
    }
}

/// The steps from one activity to the next, for the objects of one type.
///
/// An object takes a step from each event it takes part in to its next
/// one. Obtain edges from [`DFG::edges`].
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use oceldb::discovery::DirectlyFollowsMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("o2", "order")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .event("e2", "pay", Timestamp::from_unix_micros(10))
///     .event("e3", "place", Timestamp::from_unix_micros(20))
///     .event("e4", "pay", Timestamp::from_unix_micros(50))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .link("e3", "o2", None)
///     .link("e4", "o2", None)
///     .build()?;
///
/// let dfg = DirectlyFollowsMiner::new().mine(&ocel);
/// let edge = dfg.edges().next().unwrap();
/// assert_eq!((edge.source(), edge.target(), edge.count()), ("place", "pay", 2));
/// assert_eq!(edge.mean_duration(), Duration::from_micros(20));
/// assert_eq!(edge.min_duration(), Duration::from_micros(10));
/// assert_eq!(edge.max_duration(), Duration::from_micros(30));
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Edge<'a> {
    dfg: &'a DFG,
    row: &'a EdgeRow,
}

impl<'a> Edge<'a> {
    /// Returns the name of the type of the objects that take these steps.
    pub fn otype(self) -> &'a str {
        self.dfg.otype(self.row.otype)
    }

    /// Returns the name of the activity that comes first.
    pub fn source(self) -> &'a str {
        self.dfg.activity(self.row.source)
    }

    /// Returns the name of the activity that directly follows.
    pub fn target(self) -> &'a str {
        self.dfg.activity(self.row.target)
    }

    /// Returns how many steps there are, over all objects.
    ///
    /// Ten objects that go from one event to the next together take ten
    /// steps. An object that repeats the two activities takes several.
    pub fn count(self) -> u64 {
        self.row.steps.count
    }

    /// Returns the mean time between the two events, rounded down to
    /// microseconds.
    pub fn mean_duration(self) -> Duration {
        let steps = &self.row.steps;
        // The mean is at most `max`, which is a `u64`.
        Duration::from_micros((steps.total / u128::from(steps.count)) as u64)
    }

    /// Returns the shortest time between the two events.
    ///
    /// Zero if events of one object have equal timestamps.
    pub fn min_duration(self) -> Duration {
        Duration::from_micros(self.row.steps.min)
    }

    /// Returns the longest time between the two events.
    pub fn max_duration(self) -> Duration {
        Duration::from_micros(self.row.steps.max)
    }
}

/// An object type with an activity that involves it.
///
/// The steps into the activity and its [`starts`](Self::starts) add up to
/// its [participations](Involvement::participations). So do the steps out
/// of it and its [`ends`](Self::ends). This does not hold for a graph
/// [without divergence](DFG::without_divergence), which lacks steps.
///
/// Obtain pairs from [`DFG::pairs`].
///
/// # Examples
///
/// ```
/// use oceldb::discovery::DirectlyFollowsMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "place", Timestamp::from_unix_micros(0))
///     .event("e2", "pay", Timestamp::from_unix_micros(1))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .build()?;
///
/// let dfg = DirectlyFollowsMiner::new().mine(&ocel);
/// let pay = dfg.pairs().find(|p| p.activity() == "pay").unwrap();
/// assert_eq!((pay.otype(), pay.starts(), pay.ends()), ("order", 0, 1));
/// assert_eq!(pay.involvement().participations(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Pair<'a> {
    dfg: &'a DFG,
    /// In the pairs.
    index: usize,
}

impl<'a> Pair<'a> {
    /// Returns the name of the object type.
    pub fn otype(self) -> &'a str {
        let otype = self.row().map_or(u32::MAX, |row| row.otype);
        self.dfg.otype(otype)
    }

    /// Returns the name of the activity.
    pub fn activity(self) -> &'a str {
        let activity = self.row().map_or(u32::MAX, |row| row.activity);
        self.dfg.activity(activity)
    }

    /// Returns how many objects of the type have their first event here.
    pub fn starts(self) -> u64 {
        self.ends_here().starts
    }

    /// Returns how many objects of the type have their last event here.
    pub fn ends(self) -> u64 {
        self.ends_here().ends
    }

    /// Returns how the events of the activity involve the objects of the
    /// type.
    pub fn involvement(self) -> Involvement {
        self.row().map(|row| row.involvement).unwrap_or_default()
    }

    fn row(self) -> Option<&'a PairRow> {
        self.dfg.pairs.get(self.index)
    }

    fn ends_here(self) -> Ends {
        self.row().map(|row| row.ends).unwrap_or_default()
    }
}

/// How the events of one activity involve the objects of one type.
///
/// An activity is called convergent, deficient or divergent for a type if
/// the count of that name is not zero. The counts tell how often that
/// happens, so that rare exceptions can be told apart.
///
/// Each [`Pair`] of a [`DFG`] has one.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::DirectlyFollowsMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// // One forklift weighs two containers, one after the other.
/// let ocel = OCEL::builder()
///     .object("f1", "forklift")
///     .object("c1", "container")
///     .object("c2", "container")
///     .event("e1", "weigh", Timestamp::from_unix_micros(0))
///     .event("e2", "weigh", Timestamp::from_unix_micros(1))
///     .link("e1", "f1", None)
///     .link("e1", "c1", None)
///     .link("e2", "f1", None)
///     .link("e2", "c2", None)
///     .build()?;
///
/// let dfg = DirectlyFollowsMiner::new().mine(&ocel);
/// let forklift = dfg.pairs().find(|p| p.otype() == "forklift").unwrap().involvement();
/// assert_eq!(forklift.participations(), 2);
/// assert!(!forklift.is_convergent() && !forklift.is_deficient());
/// // Both events have the same forklift but other containers.
/// assert!(forklift.is_divergent());
/// assert_eq!(forklift.divergent_events(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Involvement {
    pub(crate) participations: u64,
    pub(crate) related: u64,
    pub(crate) convergent: u64,
    pub(crate) deficient: u64,
    pub(crate) divergent: u64,
}

impl Involvement {
    /// Returns how often an object of the type takes part in an event of
    /// the activity.
    ///
    /// Several objects in one event count separately, several links
    /// between one event and one object count once.
    pub fn participations(self) -> u64 {
        self.participations
    }

    /// Returns the number of events of the activity with at least one
    /// object of the type.
    pub fn related_events(self) -> u64 {
        self.related
    }

    /// Returns the number of events with several objects of the type.
    ///
    /// The activity is convergent for the type if this is not zero: one
    /// event handles many objects at once, such as an order with several
    /// items.
    pub fn convergent_events(self) -> u64 {
        self.convergent
    }

    /// Returns the number of events of the activity without an object of
    /// the type.
    ///
    /// The activity is deficient for the type if this is not zero: the type
    /// is optional for the activity. Together with
    /// [`related_events`](Self::related_events) this is the number of events
    /// of the activity.
    pub fn deficient_events(self) -> u64 {
        self.deficient
    }

    /// Returns the number of events that make the type divergent for the
    /// activity.
    ///
    /// The type is divergent if two events have the same objects of the
    /// type, but not the same objects in total. This is the smallest number
    /// of events to leave out so that no such two events remain.
    ///
    /// For example, a forklift weighs a different container in each of 100
    /// events. Then 99 events are divergent for the type of the forklift and
    /// none for the type of the containers.
    pub fn divergent_events(self) -> u64 {
        self.divergent
    }

    /// Returns whether some event has several objects of the type.
    pub fn is_convergent(self) -> bool {
        self.convergent > 0
    }

    /// Returns whether some event of the activity has no object of the
    /// type.
    pub fn is_deficient(self) -> bool {
        self.deficient > 0
    }

    /// Returns whether the type is divergent for the activity.
    ///
    /// See [`divergent_events`](Self::divergent_events).
    pub fn is_divergent(self) -> bool {
        self.divergent > 0
    }
}

/// The positions of arcs that form a strongest path to every node that can
/// be reached.
///
/// An arc is a node it leaves, a node it enters and a weight, with nodes
/// given by their positions. A path enters the graph at a node with the strength in `entries` and is as
/// strong as its weakest part. Among equally strong paths, heavier arcs are
/// preferred. This is Dijkstra's algorithm with the minimum in place of the
/// sum.
fn strongest(entries: &[u64], arcs: &[(usize, usize, u64)]) -> Vec<usize> {
    let mut leaving = vec![Vec::new(); entries.len()];
    for (i, &(from, _, _)) in arcs.iter().enumerate() {
        leaving[from].push(i);
    }
    // The strength of a path, the weight of its last part, the node it leads
    // to, and its last arc unless it enters the graph there.
    let mut paths = BinaryHeap::new();
    for (node, &strength) in entries.iter().enumerate() {
        if strength > 0 {
            paths.push((strength, strength, Reverse(node), None));
        }
    }
    let mut reached = vec![false; entries.len()];
    let mut kept = Vec::new();
    while let Some((strength, _, Reverse(node), last)) = paths.pop() {
        if std::mem::replace(&mut reached[node], true) {
            continue;
        }
        kept.extend(last);
        for &i in &leaving[node] {
            let (_, to, weight) = arcs[i];
            paths.push((strength.min(weight), weight, Reverse(to), Some(i)));
        }
    }
    kept
}

impl fmt::Debug for DFG {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("DFG")
            .field("edges", &self.edges.len())
            .field("pairs", &self.pairs.len())
            .finish()
    }
}

impl fmt::Debug for Edge<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Edge")
            .field("otype", &self.otype())
            .field("source", &self.source())
            .field("target", &self.target())
            .field("count", &self.count())
            .finish()
    }
}

impl fmt::Debug for Pair<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pair")
            .field("otype", &self.otype())
            .field("activity", &self.activity())
            .field("involvement", &self.involvement())
            .finish()
    }
}
