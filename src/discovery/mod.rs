//! Discover process models from a log.
//!
//! Each method is a miner: a struct that holds its options, with a method
//! `mine` from a log, or from another model, to a model in
//! [`crate::models`]. A miner without options is made with `new`.
//!
//! Each method has its own folder, such as `inductive/`. `graph.rs` holds
//! algorithms on plain weighted graphs that the methods and the filters of
//! the models share.

mod directly_follows;
pub(crate) mod graph;
mod inductive;

pub use directly_follows::DirectlyFollowsMiner;
pub(crate) use directly_follows::involvement;
pub use inductive::InductiveMiner;
