//! Restrict one immutable OCEL using graph traversals.

mod error;
mod mask;
mod materialize;

use crate::query::{EventVar, ObjectVar, QueryError, Traversal};
use crate::{OCEL, Query};
pub use error::FilterError;
use mask::Masks;

/// A lazy plan for restricting the events and objects of an [`OCEL`].
///
/// Every clause reads the original OCEL. Clauses ending at the same
/// kind of record intersect. A kind without a clause stays unrestricted.
/// Only [`build`](Self::build) evaluates the plan and writes a new OCEL.
///
/// # Examples
///
/// Keep shipment events and only the objects involved in those shipments.
///
/// ```
/// use oceldb::{Filter, FilterError, OCEL};
///
/// fn shipments(ocel: &OCEL) -> Result<OCEL, FilterError> {
///     Filter::new(ocel)
///         .keep(|q| q.events().with_activity("ship"))
///         .keep(|q| q.events().with_activity("ship").objects())
///         .build()
/// }
/// ```
#[derive(Clone, Debug)]
#[must_use = "call build() to create the restricted OCEL"]
pub struct Filter<'a> {
    ocel: &'a OCEL,
    clauses: Vec<Clause<'a>>,
}

impl<'a> Filter<'a> {
    /// Starts with all events and objects allowed.
    pub fn new(ocel: &'a OCEL) -> Self {
        Self {
            ocel,
            clauses: Vec::new(),
        }
    }

    /// Keeps the events or objects at the end of a traversal.
    ///
    /// The closure runs once to build a traversal on the original OCEL.
    /// Its final role must implement [`FilterTarget`]. For example,
    /// `q.events().with_activity("ship").objects()` restricts objects and
    /// leaves events alone. Bindings may affect which matches qualify,
    /// but repeated matches keep a record only once.
    ///
    /// To keep either of two activities, use one clause with
    /// `q.events().with_activities(["pay", "ship"])`.
    pub fn keep<S: FilterTarget>(
        mut self,
        select: impl FnOnce(Query<'a>) -> Traversal<'a, S>,
    ) -> Self {
        let path = select(Query::new(self.ocel));
        self.clauses.push(S::clause(path));
        self
    }

    /// Writes the restricted OCEL to an independent temporary store.
    ///
    /// All declarations survive, along with the values and complete histories
    /// of retained records. A link or relation survives exactly when both
    /// endpoints survive. Records keep their external IDs and relative order.
    ///
    /// Each call creates a new store, even with no clauses. The result can
    /// outlive the input. See [`OCELBuilder::build`](crate::OCELBuilder::build)
    /// for the lifetime of the temporary files.
    ///
    /// # Errors
    ///
    /// Returns [`FilterError::Query`] for the first invalid clause, including a
    /// traversal from another OCEL, or [`FilterError::Build`] if the builder
    /// cannot create the store.
    pub fn build(&self) -> Result<OCEL, FilterError> {
        let masks = self.masks().map_err(FilterError::Query)?;
        materialize::build(&self.ocel.store, &masks).map_err(FilterError::Build)
    }

    /// Evaluate in declaration order so the first invalid clause wins,
    /// even when an earlier clause selected no records.
    fn masks(&self) -> Result<Masks, QueryError> {
        let store = self.ocel.store.as_ref();
        let mut masks = Masks::new(store);
        for clause in &self.clauses {
            match clause {
                Clause::Events(path) => masks.events.restrict(path.keys(store)?),
                Clause::Objects(path) => masks.objects.restrict(path.keys(store)?),
            }
        }
        Ok(masks)
    }
}

/// A traversal ending at a record kind supported by [`Filter::keep`].
#[derive(Clone, Debug)]
pub enum Clause<'a> {
    Events(Traversal<'a, EventVar>),
    Objects(Traversal<'a, ObjectVar>),
}

/// A role that can end a traversal passed to [`Filter::keep`].
///
/// This trait is sealed. Only [`EventVar`] and [`ObjectVar`] implement it.
pub trait FilterTarget: sealed::Sealed {}

impl FilterTarget for EventVar {}
impl FilterTarget for ObjectVar {}

mod sealed {
    use super::{Clause, EventVar, ObjectVar, Traversal};

    pub trait Sealed: Sized {
        #[doc(hidden)]
        fn clause(path: Traversal<'_, Self>) -> Clause<'_>;
    }

    impl Sealed for EventVar {
        fn clause(path: Traversal<'_, Self>) -> Clause<'_> {
            Clause::Events(path)
        }
    }

    impl Sealed for ObjectVar {
        fn clause(path: Traversal<'_, Self>) -> Clause<'_> {
            Clause::Objects(path)
        }
    }
}
