//! Process models.
//!
//! A model is plain data that names the object types and activities it is
//! about, but does not hold a log. Models come from [`crate::discovery`];
//! filters on a model return a model of the same kind.

pub(crate) mod dfg;
mod tree;

pub use dfg::{DFG, Edge, Involvement, Pair};
pub use tree::{Arc, ArityError, Kind, Leaf, Operator, ProcessTree};
