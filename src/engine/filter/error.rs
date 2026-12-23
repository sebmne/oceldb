//! Errors reported while restricting an OCEL.

use std::fmt;

use crate::{BuildError, QueryError};

/// A failure to evaluate or materialize a [`Filter`](crate::Filter).
#[derive(Debug)]
#[non_exhaustive]
pub enum FilterError {
    /// A traversal could not be evaluated on the input OCEL.
    Query(QueryError),
    /// The builder could not create the restricted OCEL.
    Build(BuildError),
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Query(error) => write!(f, "could not evaluate filter: {error}"),
            Self::Build(error) => write!(f, "could not build restricted OCEL: {error}"),
        }
    }
}

impl std::error::Error for FilterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Query(error) => Some(error),
            Self::Build(error) => Some(error),
        }
    }
}
