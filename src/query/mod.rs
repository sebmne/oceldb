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
//! The module [`path`](crate::expr) lists all steps and conditions.
//!
//! # Keep earlier records
//!
//! A query returns the records of its last step. [`bind`](Steps::bind) keeps
//! those of an earlier one as well, as further columns and for later
//! filters. See [`binding`](crate::expr::binding) for an example.

//   mod.rs      where a query starts, and how it ends
//   output.rs   the result as an Arrow batch
//   error.rs    why a query has no result
//
// expr/ has the steps in between. engine/ finds the records.

mod error;
mod output;

pub use arrow_array::RecordBatch;
pub use error::QueryError;

use crate::expr::binding::BindingSpec;
use crate::expr::language::{Kind, Path, Step};
use crate::expr::origin::Set;
use crate::expr::{EventVar, ObjectVar, Steps};
use crate::{OCEL, engine};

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

/// The origin of a query that starts at all events or all objects of a log.
///
/// A path inside a condition starts at a [`Scope`](crate::expr::Scope) instead.
#[derive(Clone, Copy, Debug)]
pub struct Log<'a> {
    ocel: &'a OCEL,
}

impl Set for Log<'_> {}

impl<S> Steps<Log<'_>, S> {
    /// Keeps the current record in the result and for later filters.
    ///
    /// Pass a name such as `"order"`, or a [`binding`](crate::expr::binding) to read
    /// its properties later. The following steps start at each kept record on its
    /// own, so the result has one row for every combination of kept records and
    /// the last record.
    ///
    /// A name must not be empty or contain a dot, and each name can be used once.
    /// [`Self::collect`] checks this.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::expr::binding;
    /// use oceldb::{OCEL, Query, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("p1", "pay", t(10))
    ///     .event("p2", "pay", t(20))
    ///     .event("s1", "ship", t(30))
    ///     .link("p1", "o1", None)
    ///     .link("p2", "o1", None)
    ///     .link("s1", "o1", None)
    ///     .build()?;
    ///
    /// let payment = binding::event("payment");
    /// let pairs = Query::new(&ocel)
    ///     .events()
    ///     .with_activity("pay")
    ///     .bind(payment)
    ///     .objects()
    ///     .events()
    ///     .after(payment.time())
    ///     .bind("later")
    ///     .collect()?;
    /// // p1 with p2, p1 with s1, and p2 with s1.
    /// assert_eq!(pairs.num_rows(), 3);
    /// assert!(pairs.column_by_name("payment.id").is_some());
    /// assert!(pairs.column_by_name("later.activity").is_some());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn bind(&self, binding: impl Into<BindingSpec<S>>) -> Self {
        self.then(Step::Bind(binding.into().bound))
    }

    /// Returns the records as one Arrow batch.
    ///
    /// | Record | Columns |
    /// |---|---|
    /// | Event | `id`, `activity`, `time` |
    /// | Object | `id`, `otype` |
    /// | Link | `event`, `object`, `qualifier` |
    /// | Relation | `source`, `target`, `qualifier` |
    /// | Pair | `id` and `otype` of its `object`, then `id`, `activity` and `time` of its `source` and `target`, such as `object.id` |
    ///
    /// The columns of each record kept by [`Self::bind`] come first and start
    /// with its name and a dot, such as `order.id`. The last record follows
    /// without a name, unless it is kept itself. Only `qualifier` and included
    /// attributes can be null.
    ///
    /// The rows have no particular order. The columns do not depend on the rows,
    /// so an empty result has them as well. Each call runs the query again, and
    /// the batch does not borrow the log.
    ///
    /// # Errors
    ///
    /// Returns [`QueryError::Plan`] if a name, a type or a step does not fit the
    /// log, whether or not any record matches. [`PlanError`](crate::PlanError)
    /// lists the reasons. An unknown ID or qualifier is no error and matches
    /// nothing. Returns [`QueryError::Arrow`] if the batch cannot be built.
    ///
    /// # Examples
    ///
    /// ```
    /// use arrow_array::cast::AsArray;
    /// use oceldb::{OCEL, PlanError, Query, QueryError};
    ///
    /// let ocel = OCEL::builder().object("o1", "order").build()?;
    ///
    /// let objects = Query::new(&ocel).objects();
    /// let batch = objects.collect()?;
    /// let ids = batch.column_by_name("id").unwrap().as_string::<i64>();
    /// assert_eq!(ids.value(0), "o1");
    ///
    /// let typo = objects.with_otype("ordr").collect();
    /// assert!(matches!(typo, Err(QueryError::Plan(PlanError::UnknownOType(_)))));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn collect(&self) -> Result<RecordBatch, QueryError> {
        collect(&self.path, self.origin.ocel)
    }
}

/// Runs a path that starts at all events or all objects of the log.
#[doc(hidden)]
pub fn collect(path: &Path, ocel: &OCEL) -> Result<RecordBatch, QueryError> {
    let store = &ocel.store;
    output::batch(&engine::answer(path, store)?, store)
}
