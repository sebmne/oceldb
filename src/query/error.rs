//! Errors reported when planning or executing a traversal.

use std::fmt;

use arrow_schema::ArrowError;

use crate::DataType;

/// A failure to validate, bind or materialize a query.
#[derive(Debug)]
#[non_exhaustive]
pub enum QueryError {
    /// The OCEL has no activity declaration with this name.
    UnknownActivity(String),
    /// The OCEL has no object type declaration with this name.
    UnknownOType(String),
    /// No declaration has this name on the queried side of the OCEL.
    UnknownField(String),
    /// A bare field name refers to declarations of more than one type.
    AmbiguousField(String),
    /// The field exists, but none of its declarations has the requested type.
    FieldTypeMismatch {
        /// The field name used in the filter.
        name: String,
        /// The type requested by the expression.
        expected: DataType,
    },
    /// The traversal contains an invalid binding or an unsupported operation.
    InvalidPlan(String),
    /// Arrow rejected the result columns.
    Arrow(ArrowError),
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownActivity(name) => write!(f, "unknown activity {name:?}"),
            Self::UnknownOType(name) => write!(f, "unknown object type {name:?}"),
            Self::UnknownField(name) => write!(f, "unknown field {name:?}"),
            Self::AmbiguousField(name) => write!(
                f,
                "field {name:?} has multiple types, use a typed selector from query::field"
            ),
            Self::FieldTypeMismatch { name, expected } => {
                write!(f, "field {name:?} has no declaration of type {expected}")
            }
            Self::InvalidPlan(reason) => write!(f, "invalid query plan: {reason}"),
            Self::Arrow(error) => write!(f, "could not build Arrow batch: {error}"),
        }
    }
}

impl std::error::Error for QueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Arrow(error) => Some(error),
            _ => None,
        }
    }
}
