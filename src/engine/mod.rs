//! Finds records of a log by following its links and relations.
//!
//! A [`Path`] says what to find. [`answer`] returns the rows that it leads
//! to in the whole log, together with the records it binds. [`find`] returns
//! the records at its end in a part of the log.

//   path.rs    what to find, as plain data
//   plan/      finds the names in a log and decides how to follow the path
//   run/       follows the plan with the algebra
//   error.rs   why a path does not fit a log
//
// plan/ reads path.rs, and run/ uses both. The engine only knows algebra/,
// not who asks.

mod error;
pub(crate) mod path;
mod plan;
mod run;

pub use error::PlanError;
pub(crate) use run::Answer;

use crate::algebra::{Log, Set, Sublog};
use path::{Path, Row};
use plan::Plan;

/// The rows at the end of a path, together with its bound records.
pub(crate) fn answer<'a>(path: &'a Path, log: &'a Log) -> Result<Answer<'a>, PlanError> {
    Ok(Answer::new(Plan::new(path, log)?, log))
}

/// The records at the end of a path that only uses this part of the log.
///
/// A path without any step starts at all records of its kind, also at those
/// outside of this part.
pub(crate) fn find(path: &Path, log: &Log, part: &Sublog) -> Result<Set<Row>, PlanError> {
    Ok(run::ends(&Plan::within(path, log, part)?, log))
}
