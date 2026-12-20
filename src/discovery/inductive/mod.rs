//! [`InductiveMiner`], the Inductive Miner on the directly-follows graph
//! of a log (IMd), with the filter of IMf.
//!
//! The miner follows Leemans, *Robust Process Mining with Guarantees*
//! (PhD thesis, Eindhoven, 2017): it looks for a cut that splits the
//! activities into groups, splits the graph by it, and goes on with each
//! part. A part remembers how often objects skip it, which a graph alone
//! cannot show after the split.
//!
//! The object-centric part follows van Detten et al.
//! ([ICPM 2024](https://doi.org/10.1109/ICPM63005.2024.10680659)): the
//! edges of all object types without divergence form one graph.

//!
//! `part.rs` holds a part of the graph and how a cut splits it, `cuts.rs`
//! finds the cuts, and `fall_through.rs` handles a part without a cut.

mod cuts;
mod fall_through;
mod part;

use part::Part;

use super::DirectlyFollowsMiner;
use crate::OCEL;
use crate::models::ProcessTree;

/// Discovers a process tree from a log.
///
/// Mines the [directly-follows graph](super::DirectlyFollowsMiner) of the
/// log without the edges that divergence explains, as
/// [`DFG::without_divergence`](crate::models::DFG::without_divergence) gives it. The edges of all object types form
/// one graph, with the starts and ends of all types. The leaves of the tree
/// have the [involvements](crate::models::Involvements) of the log.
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
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct InductiveMiner {
    noise: f64,
}

impl InductiveMiner {
    /// Returns a miner with the default options: it keeps all behaviour.
    ///
    /// Equivalent to [`Self::default`].
    pub const fn new() -> Self {
        Self { noise: 0.0 }
    }

    /// Sets how rare an edge may be before the miner leaves it out.
    ///
    /// The miner filters in each part of the graph, as the Inductive Miner
    /// – infrequent (IMf) of Leemans does:
    ///
    /// - The miner first looks for a cut in the part as it is. Only if
    ///   there is none, it leaves out the starts rarer than `ratio` times
    ///   the most frequent start, and from each activity the edges and the
    ///   end rarer than `ratio` times the most frequent of them, and looks
    ///   again.
    /// - A single activity that objects do about once, that is skip about
    ///   as often as they repeat it, becomes the activity alone instead of
    ///   a loop or a choice with τ. "About" is within `ratio` of an even
    ///   share.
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

    /// Returns the process tree of `ocel`.
    pub fn mine(&self, ocel: &OCEL) -> ProcessTree {
        let dfg = DirectlyFollowsMiner::new().mine(ocel);
        self.mine_part(Part::of(&dfg)).annotate(dfg.involvements())
    }

    /// The tree of one part: a base case, a cut, a cut after leaving out
    /// rare behaviour, or a fall-through, in this order.
    fn mine_part(&self, part: Part<'_>) -> ProcessTree {
        if let [name] = part.names.as_slice()
            && self.noise > 0.0
            && part.about_once(self.noise)
        {
            return ProcessTree::activity(name);
        }
        if part.skips > 0 {
            let rest = Part { skips: 0, ..part };
            if rest.names.is_empty() {
                return ProcessTree::tau();
            }
            return ProcessTree::choice([ProcessTree::tau(), self.mine_part(rest)]);
        }
        match part.names.as_slice() {
            [] => return ProcessTree::tau(),
            // A single node can only have an edge to itself.
            [name] if part.arcs.is_empty() => return ProcessTree::activity(name),
            [name] => {
                return ProcessTree::looping(ProcessTree::activity(name), ProcessTree::tau());
            }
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
            Some(body) => ProcessTree::looping(self.mine_part(body), ProcessTree::tau()),
            None => {
                let redo = self.mine_part(fall_through::flower(part));
                ProcessTree::looping(ProcessTree::tau(), redo)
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
