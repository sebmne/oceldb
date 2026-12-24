//! What can go wrong when a filter runs.

use std::fmt;

use crate::{BuildError, PlanError};

/// The reason why a filter has no result.
#[derive(Debug)]
#[non_exhaustive]
pub enum FilterError {
    /// A step or condition does not fit the log.
    Plan(PlanError),
    /// The remaining log could not be written.
    Build(BuildError),
}

impl From<PlanError> for FilterError {
    fn from(error: PlanError) -> Self {
        Self::Plan(error)
    }
}

impl From<BuildError> for FilterError {
    fn from(error: BuildError) -> Self {
        Self::Build(error)
    }
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => write!(f, "invalid filter: {error}"),
            Self::Build(error) => write!(f, "could not write the remaining log: {error}"),
        }
    }
}

impl std::error::Error for FilterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Plan(error) => Some(error),
            Self::Build(error) => Some(error),
        }
    }
}
