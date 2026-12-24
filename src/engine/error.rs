//! What can be wrong with a path.

use std::fmt;

use crate::DataType;

/// The reason why steps or conditions do not fit a log.
///
/// All of them are checked before any record is read, so an error does not
/// depend on the records.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum PlanError {
    /// The log does not declare an activity with this name.
    UnknownActivity(String),
    /// The log does not declare an object type with this name.
    UnknownOType(String),
    /// No activity declares an event attribute with this name, or no object type
    /// an object attribute.
    UnknownField(String),
    /// The attribute is declared with several types, and none was chosen.
    AmbiguousField(String),
    /// The attribute is declared, but never with the requested type.
    FieldTypeMismatch {
        /// The name of the attribute.
        name: String,
        /// The requested type.
        expected: DataType,
    },
    /// Steps, conditions or names do not fit together. The text says why.
    ///
    /// Examples are a name that is bound twice, a property that is read after a
    /// step without a filter of its own, and a condition that more than 64
    /// filters and bound records surround.
    Invalid(String),
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownActivity(name) => write!(f, "unknown activity {name:?}"),
            Self::UnknownOType(name) => write!(f, "unknown object type {name:?}"),
            Self::UnknownField(name) => write!(f, "unknown field {name:?}"),
            Self::AmbiguousField(name) => write!(
                f,
                "field {name:?} has several types, choose one with a selector such as `float`"
            ),
            Self::FieldTypeMismatch { name, expected } => {
                write!(f, "field {name:?} has no declaration of type {expected}")
            }
            Self::Invalid(reason) => write!(f, "{reason}"),
        }
    }
}

impl std::error::Error for PlanError {}
