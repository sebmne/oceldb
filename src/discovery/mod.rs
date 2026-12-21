//! Discover process models from a log.
//!
//! Each method is a miner: a struct that holds its options, with a method
//! `mine` from a log, or from another model, to a model in
//! [`crate::models`]. A miner without options is made with `new`.
//!
//! Each method has its own folder, such as `inductive/`.

mod directly_follows;
mod inductive;

pub use directly_follows::DirectlyFollowsMiner;
pub use inductive::InductiveMiner;
