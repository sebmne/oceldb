//! [`BuildError`]: why a log cannot be built.

use std::io;

/// The error returned when a log cannot be built.
///
/// Returned by [`OCELBuilder::build`](crate::OCELBuilder::build) and
/// [`OCELBuilder::write`](crate::OCELBuilder::write). Holds the
/// first problem found.
///
/// # Examples
///
/// ```
/// use oceldb::{BuildError, OCEL, Timestamp};
///
/// let result = OCEL::builder()
///     .event("e1", "pay", Timestamp::from_unix_micros(0))
///     .link("e1", "o1", None)
///     .build();
/// assert!(matches!(result, Err(BuildError::UnknownId(id)) if id == "o1"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum BuildError {
    /// Two events, or two objects, have the same ID. Holds the ID.
    DuplicateId(String),
    /// A link, relation or value names an event or object ID that was
    /// not added. Holds the ID.
    UnknownId(String),
    /// A value names a field that is not declared on its record's
    /// activity or object type. Holds the field's name.
    UnknownField(String),
    /// A value does not have its field's declared type, or a field is
    /// declared twice with different types. Holds the field's name.
    TypeMismatch(String),
    /// An event was given two values for one field. Holds the event's ID
    /// and the field's name.
    DuplicateValue(String, String),
    /// A record count, value block or index exceeds its position range.
    ///
    /// Dense event fields reserve slots even for events without a value.
    CapacityExceeded,
    /// An I/O operation failed while buffering, publishing or opening a store.
    Io(io::Error),
}

impl From<io::Error> for BuildError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DuplicateId(id) => write!(f, "duplicate ID {id:?}"),
            Self::UnknownId(id) => write!(f, "unknown ID {id:?}"),
            Self::UnknownField(name) => write!(f, "undeclared field {name:?}"),
            Self::TypeMismatch(name) => write!(f, "value of wrong type for field {name:?}"),
            Self::DuplicateValue(id, name) => write!(f, "two values for {id:?}, field {name:?}"),
            Self::CapacityExceeded => write!(f, "too many elements for 32-bit positions"),
            Self::Io(_) => write!(f, "reading or writing a file failed"),
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}
