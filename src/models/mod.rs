//! Process models.
//!
//! A model is plain data that names the object types and activities it is
//! about, but does not hold a log. Models come from [`crate::discovery`];
//! filters on a model return a model of the same kind.

pub(crate) mod dfg;
pub(crate) mod involvement;
mod tree;

pub use dfg::{DFG, Edge, Pair};
pub use involvement::{Involvement, Involvements, InvolvementsIter};
pub use tree::{Arc, ArityError, Kind, Leaf, Operator, ProcessTree};
