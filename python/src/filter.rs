//! `Filter`: runs the rules that `filter.py` has written down.

use std::path::PathBuf;

use oceldb::FilterError;
use pyo3::prelude::*;

use crate::builder::build_error;
use crate::expr::{Path, PlanError};
use crate::ocel::Ocel;

/// Applies the rules, each with whether it keeps its records, and stores the
/// remaining log at ``dir`` or in a temporary directory.
#[pyfunction]
pub(crate) fn reduce(
    py: Python<'_>,
    ocel: &Ocel,
    rules: Vec<(bool, Path)>,
    dir: Option<PathBuf>,
) -> PyResult<Ocel> {
    let reduced = py.detach(|| {
        let all = oceldb::Filter::new(&ocel.0);
        let filter = rules
            .into_iter()
            .fold(all, |filter, (is_kept, path)| filter.rule(is_kept, path.0));
        match dir {
            Some(dir) => filter.write(dir),
            None => filter.collect(),
        }
    });
    reduced.map(Ocel).map_err(|error| match error {
        FilterError::Plan(plan) => PlanError::new_err(plan.to_string()),
        FilterError::Build(error) => build_error(error),
        error => PlanError::new_err(error.to_string()),
    })
}
