//! [`DFG`], the object-centric directly-follows graph.
//!
//! A graph is plain data: it holds the names of its object types and
//! activities, not the log it was discovered from. It can outlive that log,
//! and graphs of two logs can be compared.
//!
//! `edge.rs` and `pair.rs` hold its two kinds of rows with their handles,
//! and `filter.rs` the filters.

mod edge;
mod filter;
mod pair;

use std::fmt::{self, Formatter};

pub use edge::{Edge, Edges};
pub(crate) use edge::{EdgeRow, Steps};
pub(crate) use pair::{Counts, PairRow};
pub use pair::{Pair, Pairs};

/// An object-centric directly-follows graph.
///
/// The nodes are activities. An [`Edge`] leads from one activity to the
/// next one of the same object, separately for each object type. A
/// [`Pair`] tells how often objects of a type take part in an activity, and
/// how many of them start and end there.
///
/// A graph comes from [`DirectlyFollowsMiner`](crate::discovery::DirectlyFollowsMiner)
/// and from its filters [`without_rare_edges`](Self::without_rare_edges) and
/// [`without_divergence`](Self::without_divergence), so it always matches a
/// log. Printing it shows its edges and its pairs as tables.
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

    /// Returns the edges, sorted by object type, source and target in the
    /// order of [`OCEL::otypes`](crate::OCEL::otypes) and
    /// [`OCEL::activities`](crate::OCEL::activities).
    pub fn edges(&self) -> Edges<'_> {
        Edges {
            dfg: self,
            rows: self.edges.iter(),
        }
    }

    /// Returns each object type with each activity that involves it,
    /// sorted like [`edges`](Self::edges).
    ///
    /// The filters keep the pairs, so they always describe the whole log.
    pub fn pairs(&self) -> Pairs<'_> {
        Pairs {
            dfg: self,
            rows: self.pairs.iter(),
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
        &self.otypes[position as usize]
    }

    fn activity(&self, position: u32) -> &str {
        &self.activities[position as usize]
    }
}

impl fmt::Debug for DFG {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("DFG")
            .field("edges", &self.edges.len())
            .field("pairs", &self.pairs.len())
            .finish()
    }
}
