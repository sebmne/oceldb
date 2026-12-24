//! What can be wrong with a query.

use std::fmt;

use arrow_schema::ArrowError;

use crate::DataType;

/// The reason why a query has no result.
///
/// [`collect`](super::Steps::collect) checks the whole query before it reads
/// any record, so an error does not depend on the records.
#[derive(Debug)]
#[non_exhaustive]
pub enum QueryError {
    /// The log does not declare an activity with this name.
    UnknownActivity(String),
    /// The log does not declare an object type with this name.
    UnknownOType(String),
    /// No activity declares an event attribute with this name, or no object type
    /// an object attribute.
    UnknownField(String),
    /// The attribute is declared with several types. Choose one with a
    /// [selector](super::field).
    AmbiguousField(String),
    /// The attribute is declared, but never with the requested type.
    FieldTypeMismatch {
        /// The name of the attribute.
        name: String,
        /// The requested type.
        expected: DataType,
    },
    /// Steps, filters or names do not fit together. The text says why.
    ///
    /// Examples are a name that is bound twice, a property that is read after a
    /// step without a filter of its own, and a filter that more than 64 filters
    /// and bound records surround.
    InvalidPlan(String),
    /// Arrow could not build the result.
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
                "field {name:?} has several types, choose one as in `field::float({name:?})`"
            ),
            Self::FieldTypeMismatch { name, expected } => {
                write!(f, "field {name:?} has no declaration of type {expected}")
            }
            Self::InvalidPlan(reason) => write!(f, "invalid query: {reason}"),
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
