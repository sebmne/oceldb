//! Build typed graph traversals over a single immutable OCEL.
//!
//! Start with [`Query::events`] or [`Query::objects`]. The type of each
//! [`Traversal`] determines which steps are available next.
//!
//! | Current role | Navigation | Properties in [`filter`](Traversal::filter) |
//! |---|---|---|
//! | [`EventVar`] | `links()`, `objects()` | `id()`, `activity()`, `time()`, `value(name)` |
//! | [`ObjectVar`] | `links()`, `events()`, `relations(direction)`, `targets()`, `sources()`, `reachable(max_depth, step)` | `id()`, `otype()`, `value_at(name, time)` |
//! | [`LinkVar`] | `events()`, `objects()` | `qualifier()` |
//! | [`RelationVar`] | `sources()`, `targets()` | `qualifier()` |
//!
//! A step keeps the identities at its destination. Parallel links and
//! relations retain their individual identities. Projecting to their
//! endpoints keeps each reachable event or object once per combination
//! of retained roles. For example, `objects().bind("obj").events()`
//! yields one row per object and event. Use a typed [binding] to read a
//! retained record's properties in a later filter.
//! Request extra Arrow columns with `bind(payment.include("amount"))`
//! or `bind(order.include_at("status", payment.time()))`. Each field
//! follows its binding's standard columns and can contain nulls.
//!
//! Use `with_id`, `with_activity`, `with_otype` or `with_qualifier` for
//! equality on the current role. Use [`Traversal::filter`] for other
//! conditions. The `_via` methods filter an edge before following it.
//! For example, `objects_via("creates")` expands to
//! `links().with_qualifier("creates").objects()`.
//! Use `with_activities(["pay", "refund"])` for a short list of activities
//! and `during(start..end)` to restrict the events to a time window.
//! The `before` and `after` methods accept a timestamp or a retained
//! event's time, for example `after(payment.time())`.
//!
//! Use [`Traversal::reachable`] to repeat an object-to-object path. For
//! example, `objects().with_id("box").reachable(3, |o| o.targets_via("contains"))`
//! visits the contents of a box through up to three levels of nesting.
//!
//! Within a filter, the same navigation methods start a relative [`Path`].
//! Use [`exists()`](Path::exists) to test whether that path has a match.
//! Use [`with`](Traversal::with) or [`without`](Traversal::without) for a
//! single existence check. For example, `events().without(|e| e.links())`
//! keeps events with no linked objects.
//!
//! In `filter`, use [`Path::at_least`], [`Path::at_most`]
//! or [`Path::exactly`] to test the number of distinct final records.
//! For example, `objects().filter(|o| o.events().with_activity("pay").exactly(1))`
//! keeps objects with one payment, even if several links lead to it.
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
