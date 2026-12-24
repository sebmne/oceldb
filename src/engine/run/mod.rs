//! Follows a route of the physical plan.
//!
//! There are three ways to do it. Which one is best depends on how many
//! records there are, so `together.rs` decides between them at every
//! condition.

//   together.rs   for many records at once, as one set
//   search.rs     from one record, until the answer is certain
//   rows.rs       for many rows, each on its own
//   cost.rs       estimates the work, on which the choice between them is based
//   memo.rs       what a search has found, for the next one
//   read.rs       reads values and tests single records

mod cost;
mod memo;
mod read;
mod rows;
mod search;
mod together;

pub(super) use memo::Memo;
pub(super) use read::read;
pub(super) use rows::join;
