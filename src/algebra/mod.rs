//! The mathematics of `docs/foundations.md`, written in Rust.
//!
//! A [`Log`] is a collection of sets and functions between them. All code
//! above this module works with these few words:
//!
//! | Mathematics | Rust | Result |
//! |---|---|---|
//! | `E`, the set of all events | `log.events` | [`Interval<E>`](Interval) |
//! | `e ∈ E` | `e` | [`Key<E>`](Key) |
//! | `activity(e)` | `log.activity(e)` | `Key<A>` |
//! | `activity(event(l))` | `log.activity(log.event(l))` | `Key<A>` |
//! | `object⁻¹({o})`, one fibre | `log.object.fibre(o)` | [`Fibre<L>`](Fibre) |
//! | `object⁻¹[S]`, the preimage | `log.object.preimage(&s)` | [`Set<L>`](Set) |
//! | `event[S]`, the image | `log.event.image(&s)` | `Set<E>` |
//! | `S ∩ T`, `S ∪ T`, `E ∖ S` | `s & &t`, `s \| &t`, `!s` | `Set<E>` |
//! | `{ e ∈ E : p(e) }` | `log.events.such_that(p)` | `Set<E>` |
//! | `eid⁻¹("e1")` | `log.event_id.find("e1")` | `Option<Key<E>>` |
//!
//! The events of a set of objects are therefore
//!
//! ```text
//! event[object⁻¹[S]]       log.event.image(&log.object.preimage(&s))
//! ```
//!
//! # Three kinds of selections
//!
//! A [`Set`] only says which records are in it. Two questions need more.
//!
//! | Type | Each record of `X` has | Question |
//! |---|---|---|
//! | [`Set<X>`](Set) | yes or no | Which records does a path reach? |
//! | [`Relation<W, X>`](Relation) | the starts that reach it | Which ones does each start reach? |
//! | [`Ranks<X>`](Ranks) | the highest rank that reaches it | Is there a later event? |
//!
//! `image` and `preimage` work on all three in the same way. The preimage
//! passes on what `f(x)` has. The image combines what the records of a
//! fibre have: with "or", with a union, or with the maximum.
//!
//! # Order
//!
//! Records are numbered in the order of the log, so events are sorted by
//! time and links by event. A [`Monotone`] function respects this order. The
//! preimage of an [`Interval`] is an interval again, which is found without
//! reading what lies in it.
//!
//! This is the only module that reads the files of the store. The API, the
//! query and everything else ask the [`Log`].

//   sort.rs      the sets as types, their elements and intervals
//   func.rs      functions between them
//   log.rs       the log: all sets, all functions and the attribute values
//   fields.rs    declared fields, and where their values are
//   set.rs, relation.rs, ranks.rs   the three kinds of selections
//   select.rs    what they have in common
//   sublog.rs    a part of a log
//   truth.rs     conditions that can be unknown

mod fields;
mod func;
mod log;
mod ranks;
mod relation;
mod select;
mod set;
mod sort;
mod sublog;
#[cfg(test)]
mod tests;
mod truth;

pub(crate) use fields::{Fields, Owner};
pub(crate) use func::{Data, Fibre, Func, Monotone, Names, With};
pub(crate) use log::Log;
pub(crate) use ranks::Ranks;
pub(crate) use relation::Relation;
pub(crate) use select::{Form, Selection};
pub(crate) use set::Set;
pub(crate) use sort::{A, E, FE, FO, H, Interval, Key, L, O, Q, R, T};
pub(crate) use sublog::Sublog;
pub(crate) use truth::Truth;
