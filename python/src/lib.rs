//! The Python module `oceldb`.
//!
//! The classes and methods have the names of the Rust API and only forward
//! to it. A Rust handle borrows its log, which Python cannot express. So each
//! class holds a clone of the log, which is cheap, and the position or name
//! from which it gets the handle again.

mod convert;
mod discovery;
mod io;
mod ocel;
mod records;
mod sequences;
mod tree;
mod types;

use pyo3::prelude::*;

/// Immutable object-centric event logs, stored as memory-mapped columns.
#[pymodule]
mod oceldb {
    #[pymodule_export]
    use crate::discovery::{
        Dfg, Edge, Involvement, Involvements, Pair, directly_follows, involvement,
    };
    #[pymodule_export]
    use crate::io::{Importer, RejectedError, Report, Warning};
    #[pymodule_export]
    use crate::ocel::Ocel;
    #[pymodule_export]
    use crate::records::{Direction, Event, Link, Object, Relation};
    #[pymodule_export]
    use crate::sequences::{Activities, Events, OTypes, Objects};
    #[pymodule_export]
    use crate::tree::{Leaf, ProcessTree, inductive};
    #[pymodule_export]
    use crate::types::{Activity, Field, OType};
}
