//! Build immutable column stores from unordered records.
//!
//! [`input`] records the insertion sequence before spilling any rows.
//! [`catalog`] keeps declarations and qualifiers resident. [`rows`] defines
//! the fixed-width keys used by [`external`] for sorting. [`mod@write`] resolves
//! references and emits forward columns and reverse indexes. [`findings`]
//! collects diagnostics for importers without changing which rows are kept.
//!
//! A failure while collecting is retained until finalization. On success
//! the temporary store belongs to the snapshot, or the staging directory
//! is renamed to the requested persistent path.

mod catalog;
mod external;
mod findings;
mod input;
mod rows;
#[cfg(test)]
mod tests;
mod write;

use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

pub(crate) use findings::Findings;
use input::Input;

use super::Snapshot;
use crate::{DataType, EffectiveTime, OCEL, Timestamp, Value};

/// Constructs an immutable [`OCEL`] from declarations, records and edges.
///
/// Chain calls or reassign the builder in a loop. Records may arrive in
/// any order. For example, a link can precede either endpoint. Activity
/// and object type names are registered on first use. Event IDs and object
/// IDs must each be unique within their own set.
///
/// # Validation
///
/// [`Self::build`] and [`Self::write`] return the first error detected.
/// The builder retains errors encountered while buffering records. It
/// checks references, value types and duplicate IDs as it resolves the
/// complete input. The first detected error can therefore differ from the
/// first invalid row in input order.
///
/// # Memory and storage
///
/// Names, field declarations and qualifiers stay in memory. The builder
/// can sort records on disk when the [buffer budget](Self::memory_limit)
/// is reached. Both finishing methods write a column store, even for
/// small inputs. Equal timestamps retain insertion order across sort runs.
///
/// # Examples
///
/// ```
/// use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};
///
/// let t = Timestamp::from_unix_micros;
/// let ocel = OCEL::builder()
///     .event_field("pay", "amount", DataType::Float)
///     .object_field("order", "status", DataType::String)
///     .link("e1", "o1", Some("order")) // before e1 and o1 exist
///     .event("e1", "pay", t(10))
///     .event_value("e1", "amount", Value::Float(9.5))
///     .object("o1", "order")
///     .object_value("o1", "status", EffectiveTime::Initial, Value::String("open"))
///     .object_value("o1", "status", t(10), Value::String("paid"))
///     .build()?;
///
/// assert_eq!(ocel.events().len(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
///
/// An event and an object may share an ID, and a field may be declared
/// again with the same type.
///
/// ```
/// use oceldb::{DataType, OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .event("x", "pay", Timestamp::from_unix_micros(0))
///     .object("x", "order")
///     .object_field("order", "status", DataType::String)
///     .object_field("order", "status", DataType::String)
///     .build()?;
///
/// assert_eq!(ocel.otype("order").unwrap().fields().len(), 1);
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Default)]
pub struct OCELBuilder {
    input: Input,
    /// The first collection error, returned when the builder is finalized.
    error: Option<BuildError>,
}

impl OCELBuilder {
    /// Sets the buffering budget for rows and strings, in bytes.
    ///
    /// The default is 1 GiB. Budgets below 1 MiB are raised to 1 MiB.
    /// Set the budget before adding rows. Sorting may use temporary files in
    /// [`std::env::temp_dir`] and preserves the same record order at any budget.
    ///
    /// This setting controls when buffers spill. The process also needs space
    /// for catalogues, file buffers and mapped pages. Allow temporary disk
    /// space in addition to the final store.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let ocel = OCEL::builder()
    ///     .memory_limit(64 << 20)
    ///     .object("o1", "order")
    ///     .build()?;
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn memory_limit(self, bytes: usize) -> Self {
        self.set_memory(bytes.max(1 << 20))
    }

    /// As `memory_limit`, without the floor: tests force every sort to
    /// spill with a few bytes.
    fn set_memory(mut self, bytes: usize) -> Self {
        self.input.set_memory(bytes);
        self
    }

    /// Declares an activity.
    ///
    /// Activities are also declared by [`event`](Self::event) and
    /// [`event_field`](Self::event_field), so this is needed only for an
    /// activity without events or fields. Declaring an activity again has
    /// no effect.
    pub fn activity(mut self, name: &str) -> Self {
        self.input.activities.intern(name);
        self
    }

    /// Declares an object type.
    ///
    /// Object types are also declared by [`object`](Self::object) and
    /// [`object_field`](Self::object_field), so this is needed only for a
    /// type without objects or fields. Declaring a type again has no
    /// effect.
    pub fn otype(mut self, name: &str) -> Self {
        self.input.otypes.intern(name);
        self
    }

    /// Declares a typed field and registers its activity on first use.
    ///
    /// Fields retain declaration order within the activity. Repeating the
    /// same declaration is harmless. Conflicting types cause [`Self::build`]
    /// or [`Self::write`] to return [`BuildError::TypeMismatch`].
    pub fn event_field(self, activity: &str, name: &str, data_type: DataType) -> Self {
        self.declare(|input| input.declare_event_field(activity, name, data_type))
    }

    /// Declares a typed field and registers its object type on first use.
    ///
    /// Fields retain declaration order within the object type. Repeating the
    /// same declaration is harmless. Conflicting types cause [`Self::build`]
    /// or [`Self::write`] to return [`BuildError::TypeMismatch`].
    pub fn object_field(self, otype: &str, name: &str, data_type: DataType) -> Self {
        self.declare(|input| input.declare_object_field(otype, name, data_type))
    }

    /// Runs a declaration and keeps its error, if it is the first.
    fn declare(mut self, step: impl FnOnce(&mut Input) -> Result<(), BuildError>) -> Self {
        if let Err(error) = step(&mut self.input) {
            self.error.get_or_insert(error);
        }
        self
    }

    /// Runs one step of collecting unless an error was found before.
    fn add(mut self, step: impl FnOnce(&mut Input) -> io::Result<()>) -> Self {
        if self.error.is_none()
            && let Err(error) = step(&mut self.input).and_then(|()| self.input.balance())
        {
            self.error = Some(error.into());
        }
        self
    }

    /// Adds an event and registers its activity on first use.
    ///
    /// [`OCEL::events`] sorts by `time` and preserves insertion order for ties.
    /// A repeated event ID produces [`BuildError::DuplicateId`] at finalization.
    pub fn event(self, id: &str, activity: &str, time: Timestamp) -> Self {
        self.add(|input| input.event(id, activity, time))
    }

    /// Adds an object and registers its type on first use.
    ///
    /// [`OCEL::objects`] groups objects by type and preserves insertion order
    /// within each group. A repeated object ID produces
    /// [`BuildError::DuplicateId`] at finalization.
    pub fn object(self, id: &str, otype: &str) -> Self {
        self.add(|input| input.object(id, otype))
    }

    /// Records a link between an event and an object.
    ///
    /// Each call creates one occurrence. Repeated links retain insertion order
    /// within each event, even with identical qualifiers. `None` and `Some("")`
    /// are distinct. Either endpoint may be added later. An unresolved ID
    /// produces [`BuildError::UnknownId`] at finalization.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .link("e1", "o1", None)
    ///     .link("e1", "o1", Some(""))
    ///     .object("o1", "order")
    ///     .event("e1", "ship", Timestamp::from_unix_micros(1))
    ///     .build()?;
    /// let event = ocel.event("e1").expect("event added above");
    /// let labels: Vec<_> = event.links().map(|l| l.qualifier()).collect();
    /// assert_eq!(labels, [None, Some("")]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn link(self, event: &str, object: &str, qualifier: Option<&str>) -> Self {
        self.add(|input| input.link(event, object, qualifier))
    }

    /// Records a directed relation from `source` to `target`.
    ///
    /// Repeated pairs and self-loops are preserved. Outgoing relations retain
    /// insertion order within their source. See [`Object::relations`](crate::Object::relations)
    /// for the reverse traversal. Either object may be added later. An unresolved
    /// endpoint produces [`BuildError::UnknownId`] at finalization.
    pub fn relation(self, source: &str, target: &str, qualifier: Option<&str>) -> Self {
        self.add(|input| input.relation(source, target, qualifier))
    }

    /// Assigns a typed value to an event field.
    ///
    /// Declare the field with [`Self::event_field`] on the event's activity.
    /// Each event accepts at most one assignment per field, including repeated
    /// assignments of the same value.
    ///
    /// # Errors
    ///
    /// [`Self::build`] and [`Self::write`] report [`BuildError::UnknownId`] for
    /// an absent event, [`BuildError::UnknownField`] for an undeclared field,
    /// [`BuildError::TypeMismatch`] for an incompatible value, or
    /// [`BuildError::DuplicateValue`] for a second assignment.
    pub fn event_value(self, event: &str, name: &str, value: Value<'_>) -> Self {
        self.add(|input| input.event_value(event, name, value))
    }

    /// Appends an assignment to an object's field history.
    ///
    /// Pass [`EffectiveTime::Initial`] for the value before the first change or
    /// a [`Timestamp`] for a change that takes effect at that instant.
    /// [`Object::history`](crate::Object::history) retains every assignment.
    /// For ties, [`Object::value_at`](crate::Object::value_at) uses the last
    /// assignment added at the requested effective time.
    ///
    /// # Errors
    ///
    /// [`Self::build`] and [`Self::write`] report [`BuildError::UnknownId`] for
    /// an absent object, [`BuildError::UnknownField`] for an undeclared field,
    /// or [`BuildError::TypeMismatch`] for an incompatible value.
    pub fn object_value(
        self,
        object: &str,
        name: &str,
        time: impl Into<EffectiveTime>,
        value: Value<'_>,
    ) -> Self {
        let time = time.into();
        self.add(|input| input.object_value(object, name, time, value))
    }

    /// Writes the store to the empty directory `dir`.
    fn write_to(self, dir: &Path) -> Result<Findings, BuildError> {
        match self.error {
            Some(error) => Err(error),
            None => write::write(self.input, dir),
        }
    }

    /// Validates the input and opens a temporary store.
    ///
    /// The store stays alive until the last clone of the returned [`OCEL`]
    /// is dropped. Use [`Self::write`] to keep it across sessions.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError`] for invalid input or exhausted position space.
    /// Temporary file, write and mapping failures produce [`BuildError::Io`].
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{BuildError, OCEL};
    ///
    /// let result = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("o1", "item")
    ///     .build();
    /// assert!(matches!(result, Err(BuildError::DuplicateId(id)) if id == "o1"));
    /// ```
    pub fn build(self) -> Result<OCEL, BuildError> {
        self.build_reporting().map(|(ocel, _)| ocel)
    }

    /// Builds a temporary log and returns diagnostics for the import report.
    pub(crate) fn build_reporting(self) -> Result<(OCEL, Findings), BuildError> {
        let temp = tempfile::Builder::new().prefix("oceldb-").tempdir()?;
        let findings = self.write_to(temp.path())?;
        let dir = temp.path().to_owned();
        let snapshot = Snapshot::open_with(&dir, Some(temp))?;
        let ocel = OCEL {
            store: Arc::new(snapshot),
        };
        Ok((ocel, findings))
    }

    /// Validates the input and opens a persistent store in a new directory.
    ///
    /// The parent of `dir` must exist. The builder writes to a staging
    /// directory beside the destination, then renames it into place and opens
    /// the completed store. Keep the files unchanged after publication. See
    /// [`OCEL::open`] for the requirements when reopening a store.
    ///
    /// # Errors
    ///
    /// Returns the validation errors described by [`Self::build`]. An existing
    /// target produces [`BuildError::Io`] with [`io::ErrorKind::AlreadyExists`].
    /// Creating, writing, renaming or mapping files can also fail. If opening
    /// fails after the rename, the completed store remains at `dir`.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let tmp = tempfile::tempdir()?;
    /// let dir = tmp.path().join("log");
    /// let ocel = OCEL::builder().object("o1", "order").write(&dir)?;
    /// drop(ocel);
    ///
    /// let ocel = OCEL::open(&dir)?;
    /// assert!(ocel.object("o1").is_some());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn write(self, dir: impl AsRef<Path>) -> Result<OCEL, BuildError> {
        self.write_reporting(dir.as_ref()).map(|(ocel, _)| ocel)
    }

    /// Publishes the store and returns diagnostics for the import report.
    pub(crate) fn write_reporting(self, dir: &Path) -> Result<(OCEL, Findings), BuildError> {
        if fs::symlink_metadata(dir).is_ok() {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "target exists").into());
        }
        // Built next to the target and renamed into place at the end, so a
        // failed write leaves nothing at `dir` and can be retried there.
        // The temporary directory is removed on failure.
        let parent = match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let temp = tempfile::Builder::new()
            .prefix(".oceldb-write-")
            .tempdir_in(parent)?;
        let findings = self.write_to(temp.path())?;
        fs::rename(temp.path(), dir)?;
        // Renamed away: nothing left for `temp` to remove.
        let _ = temp.keep();
        let ocel = OCEL {
            store: Arc::new(Snapshot::open(dir)?),
        };
        Ok((ocel, findings))
    }
}

/// The error returned when a log cannot be built.
///
/// Returned by [`OCELBuilder::build`] and [`OCELBuilder::write`]. Holds the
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
