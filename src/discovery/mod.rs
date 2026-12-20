//! Discover process models from a log.
//!
//! A model is a type of its own that is made from a log, such as
//! [`OCDFG::discover`]. It keeps a clone of the log, so its handles lead
//! back to activities, object types and their records.

mod ocdfg;

pub use ocdfg::{Edge, OCDFG, Pair};
