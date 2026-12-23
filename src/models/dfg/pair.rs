//! [`Pair`] and [`Pairs`], how object types take part in activities.

use std::fmt::{self, Formatter};
use std::slice;

use super::DFG;

/// A pair. The object type and the activity are positions in the names.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PairRow {
    pub(crate) otype: u32,
    pub(crate) activity: u32,
    pub(crate) counts: Counts,
}

/// How often objects of a type take part in an activity, how many of them
/// start and end there, and whether the type is divergent.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) participations: u64,
    pub(crate) starts: u64,
    pub(crate) ends: u64,
    pub(crate) divergent: bool,
}

/// An object type with an activity that involves it.
///
/// The steps into the activity and its [`starts`](Self::starts) add up to
/// its [`participations`](Self::participations). So do the steps out of it
/// and its [`ends`](Self::ends). This does not hold for a filtered graph,
/// which lacks steps.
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
/// assert_eq!(pay.participations(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy)]
pub struct Pair<'a> {
    dfg: &'a DFG,
    row: &'a PairRow,
}

impl<'a> Pair<'a> {
    /// Returns the name of the object type.
    pub fn otype(self) -> &'a str {
        self.dfg.otype(self.row.otype)
    }

    /// Returns the name of the activity.
    pub fn activity(self) -> &'a str {
        self.dfg.activity(self.row.activity)
    }

    /// Returns how often an object of the type takes part in an event of
    /// the activity.
    ///
    /// Several objects in one event count separately, several links
    /// between one event and one object count once.
    pub fn participations(self) -> u64 {
        self.row.counts.participations
    }

    /// Returns how many objects of the type have their first event here.
    pub fn starts(self) -> u64 {
        self.row.counts.starts
    }

    /// Returns how many objects of the type have their last event here.
    pub fn ends(self) -> u64 {
        self.row.counts.ends
    }

    /// Returns whether the type is divergent for the activity.
    ///
    /// It is if two events of the activity have the same objects of the
    /// type, but not the same objects in total. For example, a forklift
    /// weighs one container after the other: the type of the forklift is
    /// divergent, the type of the containers is not.
    ///
    /// [`DFG::without_divergence`] drops edges based on this.
    pub fn is_divergent(self) -> bool {
        self.row.counts.divergent
    }
}

/// The pairs of a graph, sorted by object type and activity.
///
/// Obtain them from [`DFG::pairs`]. The remaining pairs print as a table
/// like [`Events`](crate::Events), with their counts.
#[derive(Clone)]
pub struct Pairs<'a> {
    pub(super) dfg: &'a DFG,
    pub(super) rows: slice::Iter<'a, PairRow>,
}

impl<'a> Iterator for Pairs<'a> {
    type Item = Pair<'a>;

    fn next(&mut self) -> Option<Pair<'a>> {
        let row = self.rows.next()?;
        Some(Pair { dfg: self.dfg, row })
    }

    /// Skips `n` pairs in constant time.
    fn nth(&mut self, n: usize) -> Option<Pair<'a>> {
        let row = self.rows.nth(n)?;
        Some(Pair { dfg: self.dfg, row })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl ExactSizeIterator for Pairs<'_> {}

impl fmt::Debug for Pair<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pair")
            .field("otype", &self.otype())
            .field("activity", &self.activity())
            .field("participations", &self.participations())
            .finish()
    }
}
