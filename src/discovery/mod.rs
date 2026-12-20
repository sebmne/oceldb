//! Discover process models from a log.
//!
//! Each method is a function from a log, or from another model, to a model
//! in [`crate::models`].
//!
//! `graph.rs` holds algorithms on plain weighted graphs that the methods and
//! the filters of the models share.

mod directly_follows;
pub(crate) mod graph;
mod inductive;

pub use directly_follows::{directly_follows, involvement};
pub use inductive::inductive;
