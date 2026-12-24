//! Find what a path refers to in a log, and decide how to follow it.
//!
//! All errors arise here, before any record is read.

mod attribute;
mod condition;
mod context;
mod route;
mod values;

pub(crate) use condition::{Check, Nearest, Test, TimeBound};
pub(crate) use context::{Attribute, Side, Table};
pub(crate) use route::{Move, Route};
pub(crate) use values::Values;

use super::PlanError;
use super::path::{Kind, Path, Step};
use crate::DataType;
use crate::algebra::{Log, Sublog};
use context::Context;

/// A path that cannot fail anymore.
///
/// Every `bind` divides the path. The first route is followed for all
/// starts together, the others for each row of bound records on its own.
pub(crate) struct Plan<'a> {
    pub(crate) routes: Vec<Route<'a>>,
    /// The records of a row in the result.
    pub(crate) parts: Vec<Part<'a>>,
}

/// One record of every row, which becomes several columns.
pub(crate) struct Part<'a> {
    /// Its name, unless it is the last record and not bound.
    pub(crate) name: Option<&'a str>,
    pub(crate) kind: Kind,
    /// Attributes after the columns that every record has.
    pub(crate) included: Vec<Column<'a>>,
}

/// An attribute that becomes a column of the result.
pub(crate) struct Column<'a> {
    pub(crate) name: &'a str,
    pub(crate) data_type: DataType,
    pub(crate) value: Side<'a>,
}

impl<'a> Plan<'a> {
    pub(crate) fn new(path: &'a Path, log: &'a Log) -> Result<Self, PlanError> {
        Self::resolve(path, Context::new(log, None))
    }

    /// Only follows the links and relations that are left.
    pub(crate) fn within(
        path: &'a Path,
        log: &'a Log,
        left: &'a Sublog,
    ) -> Result<Self, PlanError> {
        Self::resolve(path, Context::new(log, Some(left)))
    }

    fn resolve(path: &'a Path, mut context: Context<'a>) -> Result<Self, PlanError> {
        let (mut routes, mut parts) = (Vec::new(), Vec::new());
        let mut start = path.start;
        let mut bindings = path.steps.iter().filter_map(|step| match step {
            Step::Bind(binding) => Some(binding),
            _ => None,
        });
        for steps in path.steps.split(|step| matches!(step, Step::Bind(_))) {
            // Conditions alone do not lead to another record.
            let is_bound = !routes.is_empty() && steps.iter().all(|step| step.end().is_none());
            let route = Route::new(start, steps, &context)?;
            start = route.end;
            routes.push(route);
            if let Some(binding) = bindings.next() {
                if is_bound {
                    let name = &binding.name;
                    let reason = format!("the record bound as {name:?} has a name already");
                    return Err(PlanError::Invalid(reason));
                }
                context = context.bind(&binding.name, start)?;
                parts.push(Part {
                    name: Some(&binding.name),
                    kind: start,
                    included: context.included(start, &binding.included)?,
                });
            } else if !is_bound {
                parts.push(Part {
                    name: None,
                    kind: start,
                    included: Vec::new(),
                });
            }
        }
        Ok(Self { routes, parts })
    }
}
