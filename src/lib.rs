//! Read, build and traverse immutable object-centric event logs (OCEL 2.0).
//!
//! An [event](Event) records what happened at a particular [time](Timestamp).
//! An [object](Object) can take part in many events and change over time.
//! Use [links](Link) to visit the objects involved in an event, and
//! [relations](Relation) to follow directed connections between objects.
//!
//! # Getting started
//!
//! Choose the entry point that matches your data.
//!
//! | Starting point | Operation |
//! |---|---|
//! | An OCEL 2.0 JSON, XML or SQLite file, or an XES file | Load it with [`OCEL::read`]. |
//! | Import options or a warning report | Start with [`OCEL::importer`]. |
//! | Records from your application | Add them with [`OCEL::builder`] and call [`build`](OCELBuilder::build). |
//! | A store directory written by oceldb | Reopen it with [`OCEL::open`]. |
//! | A log to share with another tool | Write it with [`OCEL::export`]. |
//!
//! # Read an object's state at an event
//!
//! An order starts out open. The payment changes its status at exactly the
//! time of the event. [`Object::value_at`] includes that change.
//!
//! ```
//! use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};
//!
//! let paid_at = Timestamp::from_unix_micros(1_700_000_000_000_000);
//! let ocel = OCEL::builder()
//!     .object_field("order", "status", DataType::String)
//!     .object("o1", "order")
//!     .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
//!     .object_value("o1", "status", paid_at, Value::String("paid"))
//!     .event("e1", "pay", paid_at)
//!     .link("e1", "o1", Some("order"))
//!     .build()?;
//!
//! let payment = ocel.event("e1").expect("payment added above");
//! let order = payment.links().next().expect("one linked order").object();
//! assert_eq!(order.value_at("status", payment.time())?, Some(Value::String("paid")));
//! assert_eq!(order.history("status")?.len(), 2);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Navigating a log
//!
//! | From | To | Method |
//! |---|---|---|
//! | [`OCEL`] | Ordered records | [`OCEL::events`], [`OCEL::objects`] |
//! | [`Activity`] or [`OType`] | Instances | [`Activity::events`], [`OType::objects`] |
//! | Event or object | Link occurrences | [`Event::links`], [`Object::links`] |
//! | Object | Its events, each once | [`Object::trace`] |
//! | Object | Incoming or outgoing relations | [`Object::relations`], [`Direction`] |
//! | Activity or object type | Field declarations | [`Activity::fields`], [`OType::fields`] |
//!
//! Record handles are [`Copy`] and borrow the log. Two handles compare equal
//! when they identify the same record in the same log. Cloning the log shares
//! that identity. Opening the same directory twice creates independent logs.
//!
//! Each recorded link or relation has its own identity. Two links can share
//! both endpoints and a qualifier. Counting links therefore counts occurrences.
//! To count distinct endpoints, collect the handles into a
//! [`HashSet`](std::collections::HashSet).
//!
//! [`Query`] finds records by following links and relations. [`Filter`]
//! reduces a log to the part that matters for an analysis.
//! [`OCEL::directly_follows_graph`] counts which activities follow each other.
//!
//! # Reading fields
//!
//! Resolve a [`Field`] once for repeated reads or pass its name directly.
//! [`Event::value`] and [`Object::value_at`] distinguish three outcomes.
//!
//! | Result | Meaning |
//! |---|---|
//! | `Ok(Some(value))` | The record has a value, including zero, false or empty text. |
//! | `Ok(None)` | The field is declared but has no value at the requested time. |
//! | `Err(error)` | The name or declaration is invalid for this record. See [`FieldError`]. |
//!
//! [`Values`] skips unset fields. [`History`] retains every assignment to one
//! object field, including repeated values and changes at equal times.
//!
//! # Storage and features
//!
//! A store consists of memory-mapped columns. Set [`OCELBuilder::memory_limit`]
//! to control when the builder spills buffered rows to temporary files.
//! [`OCELBuilder::build`] creates a temporary store. To keep it, use
//! [`OCELBuilder::write`] or [`Importer::import_to`](io::import::Importer::import_to).
//! Keep the files unchanged for the lifetime of every open log. See
//! [`OCEL::open`] for the trust requirements.
//!
//! The `json`, `xml` and `sqlite` features enable the corresponding [exchange
//! formats](io) and are on by default. Building and reading native stores
//! work without any of these features.

// Layout of the source, for contributors:
//
//   lib.rs      this overview and the re-exports
//   ocel.rs     OCEL: the log and its entry points
//   builder.rs  OCELBuilder: collects records, has store/ write them and
//               opens the result
//   value.rs    Value, DataType, Timestamp and EffectiveTime
//   store/      the tables of a log. Everything else reads their columns
//               directly. files/ opens, checks and writes the files, and
//               sorts on disk past its limit
//   api/        the handles, one file per kind of record
//   expr/       what users write to describe records: steps and conditions.
//               language.rs is what they write it in, as plain data
//   engine/     finds what this language describes: first a logical plan,
//               then a physical one, and then the records
//   query/      returns the records at the end of a path as a table
//   filter/     reduces a log by rules, which select records like a query
//   graph.rs    counts which activities follow each other directly
//   display/    how logs print, as tables
//   io/         OCEL 2.0 and XES files: import/ (one reader per format,
//               one set of rules for all) and export/ (one writer per format)
//
// Each layer only uses those below it. engine/ is on top of store/ and only
// knows expr/language.rs of what is above it. query/ and filter/ do not know
// each other.
// Only store/files/ knows which files there are. The rest sees tables, so
// another file format changes nothing else.

#![deny(rustdoc::broken_intra_doc_links)]

mod api;
mod builder;
mod display;
mod engine;
pub mod expr;
pub mod filter;
mod graph;
pub mod io;
mod ocel;
pub mod query;
mod store;
mod value;

pub use api::{
    Activities, Activity, Direction, Event, Events, Field, FieldError, FieldKey, Fields, History,
    Link, Links, OType, OTypes, Object, Objects, Relation, Relations, Trace, Values,
};
pub use builder::{BuildError, OCELBuilder};
pub use engine::PlanError;
pub use filter::{Filter, FilterError};
pub use ocel::OCEL;
pub use query::{Query, QueryError};
pub use value::{DataType, EffectiveTime, Timestamp, Value};

// Existing bindings and benchmark crates still import the original name.
#[doc(hidden)]
pub use ocel::OCEL as Ocel;

// The examples in the README and the documentation are compiled and run.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

#[cfg(doctest)]
#[doc = include_str!("../docs/api.md")]
struct ApiExamples;

#[cfg(doctest)]
#[doc = include_str!("../docs/storage.md")]
struct StorageExamples;

/// Paths as plain data, for the Python package. This is no public API.
#[doc(hidden)]
pub mod plain {
    pub use crate::expr::language::*;
    pub use crate::query::collect;
}
