//! [`Edge`] and [`Edges`], the steps of a graph.

use std::fmt::{self, Formatter};
use std::slice;
use std::time::Duration;

use super::DFG;

/// An edge. Object types and activities are positions in the names.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct EdgeRow {
    pub(crate) otype: u32,
    pub(crate) source: u32,
    pub(crate) target: u32,
    pub(crate) steps: Steps,
}

/// The steps of one edge and the microseconds they took.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Steps {
    pub(crate) count: u64,
    pub(crate) total: u128,
    pub(crate) min: u64,
    pub(crate) max: u64,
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

/// The edges of a graph, sorted by object type, source and target.
///
/// Obtain them from [`DFG::edges`]. The remaining edges print as a table
/// like [`Events`](crate::Events), with their counts and mean durations.
#[derive(Clone)]
pub struct Edges<'a> {
    pub(super) dfg: &'a DFG,
    pub(super) rows: slice::Iter<'a, EdgeRow>,
}

impl<'a> Iterator for Edges<'a> {
    type Item = Edge<'a>;

    fn next(&mut self) -> Option<Edge<'a>> {
        let row = self.rows.next()?;
        Some(Edge { dfg: self.dfg, row })
    }

    /// Skips `n` edges in constant time.
    fn nth(&mut self, n: usize) -> Option<Edge<'a>> {
        let row = self.rows.nth(n)?;
        Some(Edge { dfg: self.dfg, row })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl ExactSizeIterator for Edges<'_> {}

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
