//! The compiled module `oceldb._oceldb`. The Python files in `python/` add
//! the queries and filters, whose paths they write with the classes in `expr.rs`.
//!
//! The classes and methods have the names of the Rust API and only forward
//! to it. A Rust handle borrows its log, which Python cannot express. So each
//! class holds a clone of the log, which is cheap, and the position or name
//! from which it gets the handle again.

mod builder;
mod convert;
mod expr;
mod filter;
mod frame;
mod io;
mod ocel;
mod records;
mod sequences;
mod types;

use pyo3::prelude::*;

#[pymodule]
mod _oceldb {
    #[pymodule_export]
    use crate::builder::{BuildError, Builder};
    #[pymodule_export]
    use crate::expr::{Condition, Owner, Path, PlanError, Scalar, Scope, Trace};
    #[pymodule_export]
    use crate::expr::{any, collect, count, field_value, literal, read, tested_value, value_at};
    #[pymodule_export]
    use crate::filter::reduce;
    #[pymodule_export]
    use crate::io::{Importer, RejectedError, Report, Warning};
    #[pymodule_export]
    use crate::ocel::Ocel;
    #[pymodule_export]
    use crate::records::{Direction, Event, Link, Object, Relation};
    #[pymodule_export]
    use crate::sequences::{Activities, Events, OTypes, Objects};
    #[pymodule_export]
    use crate::types::{Activity, Field, OType};
}
