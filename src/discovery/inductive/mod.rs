//! [`InductiveMiner`], the Inductive Miner on the directly-follows graph
//! of a log (IMd), with the filter of IMf.
//!
//! The miner follows Leemans, *Robust Process Mining with Guarantees*
//! (PhD thesis, Eindhoven, 2017): it looks for a cut that splits the
//! activities into groups, splits the graph by it, and goes on with each
//! part. A part remembers how often objects skip it, which a graph alone
//! cannot show after the split.
//!
//! The object-centric part starts from van Detten et al.
//! ([ICPM 2024](https://doi.org/10.1109/ICPM63005.2024.10680659)): one tree
//! for all object types, from their edges without divergence. Unlike there,
//! each type counts only where it takes part. Groups of activities that
//! share no type are independent, `∧`, not a choice; a part may be skipped
//! only by a type that takes part in it; and resource types do not shape
//! the tree.

//!
//! `part.rs` holds a part of the graph and how a cut splits it, `cuts.rs`
//! finds the cuts, and `fall_through.rs` handles a part without a cut.

mod cuts;
mod fall_through;
mod part;

use part::Part;

use super::DirectlyFollowsMiner;
use crate::OCEL;
use crate::models::{Involvements, ProcessTree};

/// Discovers a process tree from a log.
///
/// Mines the [directly-follows graph](super::DirectlyFollowsMiner) of the
/// log without the edges that divergence explains, as
/// [`DFG::without_divergence`](crate::models::DFG::without_divergence)
/// gives it. The cuts look at the edges, starts and ends of all object types
/// together, but each type counts only where it takes part: a part may be
/// skipped only if objects of a type that takes part in it go past it.
///
/// [Resource types](Self::divergence_threshold), such as forklifts, do not
/// shape the tree. The leaves of the tree have the
/// [involvements](crate::models::Involvements) of all types, so they show
/// which resources do an activity.
///
/// Where no cut fits, a graph with edges from its ends back to its starts
/// becomes a loop of what remains, `↺(…, τ)`. Otherwise every activity may
/// happen in any order, `↺(τ, ×(a, b, …))`.
///
/// Every activity that some object takes part in is in exactly one leaf.
/// To leave out rare behaviour, set a
/// [noise threshold](Self::noise_threshold).
///
/// # Performance
///
/// Discovering the graph reads every link twice, see
/// [`DirectlyFollowsMiner`](super::DirectlyFollowsMiner). Mining the tree
/// is independent of the size of the log. The cuts compare all pairs of
/// activities and the tree is about as deep as there are activities, so the
/// time grows up to the cube of their number: well below a millisecond for
/// tens of activities, noticeable for thousands.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::InductiveMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// let t = Timestamp::from_unix_micros;
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("o2", "order")
///     .event("e1", "place", t(0))
///     .event("e2", "pay", t(1))
///     .event("e3", "ship", t(2))
///     .event("e4", "place", t(3))
///     .event("e5", "ship", t(4))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .link("e3", "o1", None)
///     .link("e4", "o2", None)
///     .link("e5", "o2", None)
///     .build()?;
///
/// let tree = InductiveMiner::new().mine(&ocel);
/// assert_eq!(tree.notation(), "→(place, ×(pay, τ), ship)");
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct InductiveMiner {
    noise: f64,
    divergence: f64,
    /// The resource types, sorted, if set instead of found.
    resources: Option<Vec<Box<str>>>,
}

impl Default for InductiveMiner {
    fn default() -> Self {
        Self::new()
    }
}

impl InductiveMiner {
    /// Returns a miner with the default options: it keeps all behaviour.
    ///
    /// Equivalent to [`Self::default`].
    pub const fn new() -> Self {
        Self {
            noise: 0.0,
            divergence: 0.9,
            resources: None,
        }
    }

    /// Sets how rare an edge may be before the miner leaves it out.
    ///
    /// The miner filters in each part of the graph and for each object type
    /// on its own, as the Inductive Miner – infrequent (IMf) of Leemans does
    /// for one type:
    ///
    /// - The miner first looks for a cut in the part as it is. Only if
    ///   there is none, it leaves out the starts rarer than `ratio` times
    ///   the most frequent start of the type, and from each activity the
    ///   edges and the end of the type rarer than `ratio` times the most
    ///   frequent of them, and looks again. A type with many objects thus
    ///   does not make the behaviour of a type with few look rare.
    /// - A single activity that the objects of each type do about once,
    ///   that is skip about as often as they repeat it, becomes the
    ///   activity alone instead of a loop or a choice with τ. "About" is
    ///   within `ratio` of an even share.
    ///
    /// Edges that divergence explains are never part of the graph.
    ///
    /// The default 0 keeps all behaviour, 1 only the most frequent. Values
    /// between 0.1 and 0.3 often leave out exceptions without losing the
    /// main flow. Every activity stays in exactly one leaf.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::InductiveMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // Nine orders are paid before they are shipped, one is not paid.
    /// let mut builder = OCEL::builder();
    /// for i in 0..10 {
    ///     let order = format!("o{i}");
    ///     let steps: &[&str] = match i {
    ///         0 => &["place", "ship", "archive"],
    ///         _ => &["place", "pay", "ship", "archive"],
    ///     };
    ///     builder = builder.object(&order, "order");
    ///     for (j, activity) in steps.iter().enumerate() {
    ///         let event = format!("e{i}{j}");
    ///         let time = Timestamp::from_unix_micros(4 * i + j as i64);
    ///         builder = builder.event(&event, activity, time).link(&event, &order, None);
    ///     }
    /// }
    /// let ocel = builder.build()?;
    ///
    /// let all = InductiveMiner::new().mine(&ocel);
    /// assert_eq!(all.notation(), "→(place, ×(pay, τ), ship, archive)");
    /// let tree = InductiveMiner::new().noise_threshold(0.2).mine(&ocel);
    /// assert_eq!(tree.notation(), "→(place, pay, ship, archive)");
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn noise_threshold(mut self, ratio: f64) -> Self {
        self.noise = ratio;
        self
    }

    /// Returns the noise threshold, 0 unless [set](Self::noise_threshold).
    pub fn noise(&self) -> f64 {
        self.noise
    }

    /// Sets how divergent a type must be to count as a resource.
    ///
    /// A resource, such as a forklift or a clerk, takes part in the events
    /// of many cases one after the other. The order of its events thus says
    /// nothing about the process, as a swimlane in BPMN. A type is a
    /// resource if at least `ratio` of the events it takes part in are
    /// [divergent](crate::models::Involvement::divergent_events) for it.
    /// Resources do not shape the tree, but stay in the involvements of its
    /// leaves.
    ///
    /// The default 0.9 finds types that hardly ever do two events for the
    /// same case. A `ratio` above 1 finds none. Ignored if the
    /// [resources](Self::resources) are set.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::InductiveMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // Three containers are weighed and stored. The forklift that does
    /// // it starts its day storing the first one.
    /// let mut builder = OCEL::builder().object("f", "forklift");
    /// for i in 0..3 {
    ///     let (container, weigh, store) = (format!("c{i}"), format!("w{i}"), format!("s{i}"));
    ///     builder = builder
    ///         .object(&container, "container")
    ///         .event(&weigh, "weigh", Timestamp::from_unix_micros(2 * i))
    ///         .event(&store, "store", Timestamp::from_unix_micros(2 * i + 1))
    ///         .link(&weigh, &container, None)
    ///         .link(&store, &container, None)
    ///         .link(&store, "f", None);
    ///     if i > 0 {
    ///         builder = builder.link(&weigh, "f", None);
    ///     }
    /// }
    /// let ocel = builder.build()?;
    ///
    /// // 3 of its 5 events are divergent, too few for 0.9: the forklift
    /// // seems to skip weighing.
    /// let tree = InductiveMiner::new().mine(&ocel);
    /// assert_eq!(tree.notation(), "→(×(weigh, τ), store)");
    /// let tree = InductiveMiner::new().divergence_threshold(0.5).mine(&ocel);
    /// assert_eq!(tree.notation(), "→(weigh, store)");
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn divergence_threshold(mut self, ratio: f64) -> Self {
        self.divergence = ratio;
        self
    }

    /// Returns the divergence threshold, 0.9 unless
    /// [set](Self::divergence_threshold).
    pub fn divergence(&self) -> f64 {
        self.divergence
    }

    /// Sets the resource types instead of finding them by their
    /// [divergence](Self::divergence_threshold).
    ///
    /// No other type is a resource then; an empty list makes every type
    /// shape the tree.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::InductiveMiner;
    ///
    /// let miner = InductiveMiner::new().resources(["truck", "forklift"]);
    /// assert_eq!(miner.resource_types(), Some(&["forklift".into(), "truck".into()][..]));
    /// ```
    pub fn resources<S: AsRef<str>>(mut self, types: impl IntoIterator<Item = S>) -> Self {
        let mut types: Vec<Box<str>> = types.into_iter().map(|t| t.as_ref().into()).collect();
        types.sort_unstable();
        types.dedup();
        self.resources = Some(types);
        self
    }

    /// Returns the resource types, sorted, if [set](Self::resources).
    pub fn resource_types(&self) -> Option<&[Box<str>]> {
        self.resources.as_deref()
    }

    /// Returns the process tree of `ocel`.
    pub fn mine(&self, ocel: &OCEL) -> ProcessTree {
        let dfg = DirectlyFollowsMiner::new().mine(ocel);
        let resources = self.resources_of(dfg.involvements());
        let part = Part::of(&dfg, |otype| resources.binary_search(&otype).is_ok());
        self.mine_part(part)
            .annotate_with(dfg.involvements(), self.noise)
    }

    /// The resource types of a log, sorted.
    fn resources_of<'i>(&'i self, involvements: &'i Involvements) -> Vec<&'i str> {
        if let Some(types) = &self.resources {
            return types.iter().map(|t| &**t).collect();
        }
        // The related and the divergent events of each type.
        let mut events: Vec<(&str, u64, u64)> = Vec::new();
        for (otype, _, involvement) in involvements {
            match events.last_mut() {
                Some((last, related, divergent)) if *last == otype => {
                    *related += involvement.related_events();
                    *divergent += involvement.divergent_events();
                }
                _ => events.push((
                    otype,
                    involvement.related_events(),
                    involvement.divergent_events(),
                )),
            }
        }
        let resource = |&&(_, related, divergent): &&(&str, u64, u64)| {
            related > 0 && divergent as f64 >= self.divergence * related as f64
        };
        let mut types: Vec<&str> = events.iter().filter(resource).map(|&(t, _, _)| t).collect();
        types.sort_unstable();
        types.dedup();
        types
    }

    /// The tree of one part: a base case, a cut, a cut after leaving out
    /// rare behaviour, or a fall-through, in this order.
    fn mine_part(&self, part: Part<'_>) -> ProcessTree {
        if let [name] = part.names()
            && self.noise > 0.0
            && part.about_once(self.noise)
        {
            return ProcessTree::activity(name);
        }
        // A τ goes to the types that take it: those that skip a part, and
        // those that take part in a loop.
        let all = ProcessTree::skip(part.otypes());
        if part.skips() > 0 {
            let skip = ProcessTree::skip(part.skipping());
            let rest = part.without_skips();
            if rest.names().is_empty() {
                return skip;
            }
            return ProcessTree::choice([skip, self.mine_part(rest)]);
        }
        match part.names() {
            [] => return all,
            // A single node can only have an edge to itself.
            [name] if part.arcs().is_empty() => return ProcessTree::activity(name),
            [name] => return ProcessTree::looping(ProcessTree::activity(name), all),
            _ => {}
        }
        if let Some(tree) = self.cut(&part) {
            return tree;
        }
        if self.noise > 0.0 {
            let frequent = part.without_rare(self.noise);
            if frequent != part
                && let Some(tree) = self.cut(&frequent)
            {
                return tree;
            }
        }
        match fall_through::tau_loop(&part) {
            Some(body) => ProcessTree::looping(self.mine_part(body), all),
            None => {
                let redo = self.mine_part(fall_through::flower(&part));
                ProcessTree::looping(all, redo)
            }
        }
    }

    /// The tree of the first cut that fits the part, with the tree of each
    /// of its parts.
    fn cut(&self, part: &Part<'_>) -> Option<ProcessTree> {
        let (operator, parts) = cuts::find(part)?;
        let children = parts.into_iter().map(|p| self.mine_part(p)).collect();
        ProcessTree::operator(operator, children).ok()
    }
}
