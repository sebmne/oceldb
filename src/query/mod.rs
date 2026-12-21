//! Build typed graph traversals over a single immutable OCEL.
//!
//! Start with [`Query::events`] or [`Query::objects`]. The type of each
//! [`Traversal`] determines which steps are available next.
//!
//! | Current role | Navigation | Properties in [`filter`](Traversal::filter) |
//! |---|---|---|
//! | [`EventVar`] | `links()` | `id()`, `activity()`, `time()`, `value(name)` |
//! | [`ObjectVar`] | `links()`, `relations(direction)` | `id()`, `otype()`, `value_at(name, time)` |
//! | [`LinkVar`] | `events()`, `objects()` | `qualifier()` |
//! | [`RelationVar`] | `sources()`, `targets()` | `qualifier()` |
//!
//! A step keeps the identities at its destination. Parallel links and
//! relations retain their individual identities. Projecting to their
//! endpoints keeps each reachable event or object once per combination
//! of retained roles. For example, `objects().bind("obj").links().events()`
//! yields one row per object and event. Use a typed [binding] to read a
//! retained record's properties in a later filter.
//!
//! [`Traversal::filter`] keeps the current role. For example, use
//! `links().filter(|l| l.qualifier().eq("creates")).objects()` to
//! constrain the link before moving to the object.
//!
//! Within a filter, the same navigation methods start a relative [`Path`].
//! Use [`exists()`](Path::exists) to test whether that path has a match.
//! For example, `events().filter(|e| !e.links().exists())` describes
//! events with no linked objects.
//!
//! [`Traversal::collect`] returns a single Arrow [`RecordBatch`], including
//! an empty batch if no records match. [`Traversal::batches`] yields up to
//! 4,096 rows at a time and skips empty batches. Both preserve encounter
//! order and produce batches that own their data.

mod api;
mod error;
mod execute;
mod logical;
mod physical;
mod planner;

pub use api::{
    Condition, EventVar, LinkVar, ObjectVar, Path, Query, RelationVar, Scalar, Traversal, Var,
    binding, field,
};
pub use arrow_array::RecordBatch;
pub use error::QueryError;
