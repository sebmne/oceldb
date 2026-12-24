//! Describe records by the way that leads to them.
//!
//! A path starts at some records, and each of its [`Steps`] leads to a new
//! set. A [`Condition`] compares the properties of a record or counts what
//! a path from it leads to. A [`Query`](crate::Query) returns the records at
//! the end of a path, and the rules of a [`Filter`](crate::Filter) keep or
//! remove them. Both only read the log when they are collected.
//!
//! | Records | Steps | Properties in [`filter`](Steps::filter) |
//! |---|---|---|
//! | [`EventVar`] | `links`, `objects` | `id`, `activity`, `time`, `value` |
//! | [`ObjectVar`] | `links`, `events`, `relations`, `sources`, `targets`, `reachable` | `id`, `otype`, `value_at`, `values` |
//! | [`LinkVar`] | `events`, `objects` | `qualifier` |
//! | [`RelationVar`] | `sources`, `targets` | `qualifier` |
//!
//! Every record occurs once in a set. Two parallel links are two links, but
//! lead to one object. The rows of a result have no particular order.
//!
//! Most methods are short forms. `with_activity("pay")` stands for
//! `filter(|e| e.activity().eq("pay"))`, and `objects()` for
//! `links().objects()`.

//   steps.rs       the base methods. All others only combine these
//   shortcuts.rs   short forms, for queries, rules and conditions
//   property.rs    what a condition can read of a record
//   condition.rs   values, comparisons and conditions
//   binding.rs     names for records that a query keeps
//   field.rs       attributes by name and type
//   language.rs    what all of them write down: the language of the engine, as
//                  plain data. Names stay text until the engine looks them up
//
// query/ and filter/ hand it to the engine.

pub mod binding;
mod condition;
pub mod field;
pub(crate) mod language;
mod property;
mod shortcuts;
mod steps;

pub use condition::{Condition, Scalar, Values};
pub use language::Scope;
pub use steps::{EventVar, LinkVar, ObjectVar, RelationVar, Steps};
