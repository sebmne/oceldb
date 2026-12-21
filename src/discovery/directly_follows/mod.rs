//! [`DirectlyFollowsMiner`], which discovers a [`DFG`] from a log.
//!
//! An object *takes part* in an event if at least one link connects them.
//! The events an object takes part in are ordered, so each participation
//! has at most one next one. Mapping every such step to (object type,
//! activity, next activity) and counting gives the edges.
//!
//! What an activity does with a type depends on whole events. It can't be
//! read off the edges, so it is counted from the events of each activity.
//!
//! `rows.rs` holds the graph while it is counted and counts the steps of
//! each object, and `involvement.rs` counts how each activity involves the
//! object types.

mod involvement;
mod rows;

use rows::Rows;

use crate::OCEL;
use crate::models::DFG;
use crate::models::dfg::{EdgeRow, PairRow};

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
        let pairs = rows
            .pairs
            .into_iter()
            .map(|((otype, activity), counts)| PairRow {
                otype: otype.pos(),
                activity: activity.pos(),
                ends: counts.ends,
                involvement: counts.involvement,
            });
        let otypes = store.otypes().map(|t| store.otype_name(t).into()).collect();
        let activities = store
            .activities()
            .map(|a| store.activity_name(a).into())
            .collect();
        DFG::new(otypes, activities, edges.collect(), pairs.collect())
    }
}
