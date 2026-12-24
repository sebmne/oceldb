//! Find the records of a log by following its links and relations.
//!
//! A [`Query`] starts at all events or all objects. Each step leads to a new
//! set of records, and [`collect`](Steps::collect) returns it as an Arrow
//! [`RecordBatch`]. Nothing is read before that.
//!
//! ```
//! use oceldb::{OCEL, Query, Timestamp};
//!
//! let t = Timestamp::from_unix_micros;
//! let ocel = OCEL::builder()
//!     .object("o1", "order")
//!     .object("o2", "order")
//!     .event("p1", "pay", t(10))
//!     .event("p2", "pay", t(20))
//!     .event("p3", "pay", t(30))
//!     .link("p1", "o1", None)
//!     .link("p2", "o2", None)
//!     .link("p3", "o2", None)
//!     .build()?;
//!
//! // Orders with exactly one payment.
//! let orders = Query::new(&ocel)
//!     .objects()
//!     .with_otype("order")
//!     .filter(|order| order.events().with_activity("pay").exactly(1))
//!     .collect()?;
//! assert_eq!(orders.num_rows(), 1);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! | Records | Steps | Properties in [`filter`](Steps::filter) |
//! |---|---|---|
//! | [`EventVar`] | `links`, `objects` | `id`, `activity`, `time`, `value` |
//! | [`ObjectVar`] | `links`, `events`, `relations`, `sources`, `targets`, `reachable` | `id`, `otype`, `value_at`, `values` |
//! | [`LinkVar`] | `events`, `objects` | `qualifier` |
//! | [`RelationVar`] | `sources`, `targets` | `qualifier` |
//!
//! Every record occurs once in a set. Two parallel links are two links, but
//! lead to one object. The rows of a result have no particular order.
//!
//! Most methods are short forms. `with_activity("pay")` stands for
//! `filter(|e| e.activity().eq("pay"))`, and `objects()` for
//! `links().objects()`.
//!
//! # Keep earlier records
//!
//! A query returns the records of its last step. [`bind`](Steps::bind) keeps
//! those of an earlier one as well, as further columns and for later
//! filters. See [`binding`] for an example.

//   api/      what users write. Each method adds a step to a path
//   path.rs   what a query looks for, as plain data
//   plan/     finds the names in a log and decides how to follow the path
//   run/      follows the plan with the algebra and builds the result
//
// api/ and plan/ know path.rs, but not each other. run/ uses plan/ and
// path.rs. Only `collect` brings all of them together.

mod api;
mod error;
mod path;
mod plan;
mod run;

pub use api::{
    Condition, EventVar, LinkVar, Log, ObjectVar, RelationVar, Scalar, Scope, Steps, Values,
    binding, field,
};
pub use arrow_array::RecordBatch;
pub use error::QueryError;

use crate::OCEL;
use crate::algebra;
use path::{Kind, Path};
use plan::Plan;

fn collect(path: &Path, log: &algebra::Log) -> Result<RecordBatch, QueryError> {
    let plan = Plan::new(path, log)?;
    run::batch(&plan, log)
}

/// The starting point for queries on one [`OCEL`].
///
/// See the [module](self) for an overview.
///
/// # Examples
///
/// ```
/// use oceldb::{OCEL, Query};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("i1", "item")
///     .build()?;
///
/// let query = Query::new(&ocel);
/// assert_eq!(query.objects().collect()?.num_rows(), 2);
/// assert_eq!(query.events().collect()?.num_rows(), 0);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Query<'a> {
    ocel: &'a OCEL,
}

impl<'a> Query<'a> {
    /// Creates a starting point that borrows the log.
    pub fn new(ocel: &'a OCEL) -> Self {
        Self { ocel }
    }

    /// Returns steps that start at all events.
    pub fn events(&self) -> Steps<Log<'a>, EventVar> {
        Steps::new(Log { ocel: self.ocel }, Path::new(Kind::Event))
    }

    /// Returns steps that start at all objects.
    pub fn objects(&self) -> Steps<Log<'a>, ObjectVar> {
        Steps::new(Log { ocel: self.ocel }, Path::new(Kind::Object))
    }
}
