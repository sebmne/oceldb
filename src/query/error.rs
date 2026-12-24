//! What can go wrong when a query runs.

use std::fmt;

use arrow_schema::ArrowError;

use crate::PlanError;

/// The reason why a query has no result.
#[derive(Debug)]
#[non_exhaustive]
pub enum QueryError {
    /// A step or condition does not fit the log.
    Plan(PlanError),
    /// Arrow could not build the result.
    Arrow(ArrowError),
}

impl From<PlanError> for QueryError {
    fn from(error: PlanError) -> Self {
        Self::Plan(error)
    }
}

impl From<ArrowError> for QueryError {
    fn from(error: ArrowError) -> Self {
        Self::Arrow(error)
    }
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => write!(f, "invalid query: {error}"),
            Self::Arrow(error) => write!(f, "could not build the Arrow batch: {error}"),
        }
    }
}

impl std::error::Error for QueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Plan(error) => Some(error),
            Self::Arrow(error) => Some(error),
        }
    }
}
