//! The [`OCEL`] type: a log and its entry points.

use std::io;
use std::path::Path;
use std::sync::Arc;

use crate::algebra::Log;
use crate::io::import::{ImportError, Importer};
use crate::store::Findings;
use crate::{
    Activities, Activity, BuildError, Event, Events, OCELBuilder, OType, OTypes, Object, Objects,
};

/// An immutable log backed by memory-mapped columns.
///
/// Use [`Self::read`] to load an exchange file, [`Self::open`] to reopen
/// a native store or [`Self::builder`] to assemble a log from records.
/// [`Self::importer`] provides import options and a report of warnings.
///
/// Clones share the underlying storage and can be read on different threads.
/// Handles such as [`Event`] and [`Object`] borrow the log. Cloning a handle
/// does not copy any record data. A temporary store lives until the last
/// clone of the log is dropped.
///
/// Printing a log gives an overview: the number of events and objects, then
/// its [`Activities`] and [`OTypes`] as tables.
///
/// # Examples
///
/// ```
/// use oceldb::{OCEL, Timestamp};
///
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .event("e1", "place order", Timestamp::from_unix_micros(0))
///     .link("e1", "o1", None)
///     .build()?;
///
/// let event = ocel.event("e1").unwrap();
/// assert_eq!(event.activity().name(), "place order");
/// assert_eq!(event.links().next().unwrap().object().id(), "o1");
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone)]
pub struct OCEL {
    pub(crate) log: Arc<Log>,
}

impl OCEL {
    /// Reads an OCEL 2.0 or XES exchange file with the default import settings.
    ///
    /// The [file extension](crate::io) selects JSON, XML, SQLite or XES. Keep the
    /// input file unchanged during the call. The resulting log owns a
    /// temporary store that lives until the last clone is dropped.
    ///
    /// A successful read discards the warning report. Use [`Self::importer`]
    /// to inspect warnings or adjust the import settings. To reopen a
    /// native store directory, use [`Self::open`].
    ///
    /// # Errors
    ///
    /// Propagates [`Importer::import`] errors, including unsupported formats,
    /// validation failures and I/O errors.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # {
    /// use oceldb::OCEL;
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("orders.json");
    /// std::fs::write(&path, r#"{
    ///     "objectTypes": [{"name": "order", "attributes": []}],
    ///     "eventTypes": [],
    ///     "objects": [{"id": "o1", "type": "order"}],
    ///     "events": []
    /// }"#)?;
    ///
    /// let ocel = OCEL::read(&path)?;
    /// assert_eq!(ocel.objects().len(), 1);
    /// # }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn read(path: impl AsRef<Path>) -> Result<Self, ImportError> {
        Self::importer().import(path).map(|(ocel, _)| ocel)
    }

    /// Returns a configurable [`Importer`] with the same defaults as [`Self::read`].
    ///
    /// [`Importer::import`] returns the log and its warning report.
    /// Use [`Importer::import_to`] to keep the store for later use with
    /// [`Self::open`].
    ///
    /// # Examples
    ///
    /// Inspect a warning about an undeclared object type.
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # {
    /// use oceldb::OCEL;
    /// use oceldb::io::import::Issue;
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("orders.json");
    /// std::fs::write(&path, r#"{
    ///     "objectTypes": [], "eventTypes": [], "events": [],
    ///     "objects": [{"id": "o1", "type": "order"}]
    /// }"#)?;
    ///
    /// let (ocel, report) = OCEL::importer()
    ///     .memory_limit(512 << 20)
    ///     .import(&path)?;
    /// assert!(ocel.otype("order").is_some());
    /// assert_eq!(report.count(Issue::UndeclaredType), 1);
    /// # }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn importer() -> Importer {
        Importer::new()
    }

    /// Returns an empty [`OCELBuilder`] with the default memory budget.
    ///
    /// Finish with [`OCELBuilder::build`] for a temporary log or
    /// [`OCELBuilder::write`] for a persistent store.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, OCELBuilder};
    ///
    /// let builder: OCELBuilder = OCEL::builder();
    /// let ocel = builder.activity("ship").build()?;
    /// assert_eq!(ocel.activities().len(), 1);
    /// assert_eq!(ocel.events().len(), 0);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn builder() -> OCELBuilder {
        OCELBuilder::default()
    }

    /// Opens a persistent store created by [`OCELBuilder::write`] or
    /// [`Importer::import_to`].
    ///
    /// Pass the store directory. For an OCEL 2.0 exchange file, use
    /// [`Self::read`].
    ///
    /// # File integrity
    ///
    /// Only open complete, unmodified stores produced by a compatible writer.
    /// Keep all files intact while the log or any clone is alive. The mapping
    /// does not prevent another process from writing to the files. Invalid
    /// string offsets, invalid UTF-8 or changes to mapped data can cause
    /// undefined behavior.
    ///
    /// # Performance
    ///
    /// Opening maps the column files and checks the manifest, column sizes
    /// and selected boundaries. Builds with debug assertions also scan the
    /// contents to check indexes, ordering and values.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if a required file cannot be opened or mapped,
    /// the manifest is unsupported, or a structural check fails. A successful
    /// open does not certify the integrity of arbitrary files.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("log");
    /// let ocel = OCEL::builder().object("o1", "order").write(&path)?;
    /// let shared = ocel.clone();
    /// let reopened = OCEL::open(&path)?;
    ///
    /// // Only the clone shares the original log's identity.
    /// let order = ocel.object("o1").expect("order added above");
    /// let other = reopened.object("o1").expect("same data on disk");
    /// assert_eq!(shared.object("o1"), Some(order));
    /// assert_eq!(order.id(), other.id());
    /// assert_ne!(order, other);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[inline]
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            log: Arc::new(Log::open(dir.as_ref())?),
        })
    }

    /// Writes the log to an OCEL 2.0 exchange file.
    ///
    /// The [file extension](crate::io) selects the format. The parent
    /// directory must exist. An existing file is replaced only after the
    /// new file has been written successfully. See the [round-trip
    /// notes](crate::io::export) for format-specific limitations.
    ///
    /// # Errors
    ///
    /// Propagates errors from [`export`](crate::io::export::export), including
    /// unsupported formats, unrepresentable XML characters and I/O failures.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "xml")]
    /// # {
    /// use oceldb::OCEL;
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("orders.xml");
    /// let ocel = OCEL::builder().object("o1", "order").build()?;
    /// ocel.export(&path)?;
    /// let copy = OCEL::read(&path)?;
    /// assert!(copy.object("o1").is_some());
    /// # }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn export(&self, path: impl AsRef<Path>) -> io::Result<()> {
        crate::io::export::export(self, path)
    }

    /// Returns all events, in time order.
    ///
    /// Events with equal timestamps are in the order they were added to
    /// the builder.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let t = Timestamp::from_unix_micros;
    /// let ocel = OCEL::builder()
    ///     .event("late", "ship", t(20))
    ///     .event("early", "pay", t(10))
    ///     .build()?;
    ///
    /// let ids: Vec<_> = ocel.events().map(|e| e.id()).collect();
    /// assert_eq!(ids, ["early", "late"]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn events(&self) -> Events<'_> {
        Events {
            ocel: self,
            keys: self.log.events.iter(),
        }
    }

    /// Looks up an event by its external ID.
    ///
    /// Returns `None` for an unknown ID. The lookup uses the event ID index.
    /// Events and objects have separate ID namespaces.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .event("e1", "pay", Timestamp::from_unix_micros(0))
    ///     .build()?;
    ///
    /// assert_eq!(ocel.event("e1").map(|e| e.id()), Some("e1"));
    /// assert!(ocel.event("e2").is_none());
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn event(&self, id: &str) -> Option<Event<'_>> {
        let key = self.log.event_id.find(id)?;
        Some(Event { ocel: self, key })
    }

    /// Returns all objects grouped by type.
    ///
    /// Groups follow [`Self::otypes`]. Within each group, objects appear
    /// in the order they were added to the builder.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .object("i1", "item")
    ///     .object("o2", "order")
    ///     .build()?;
    ///
    /// let ids: Vec<_> = ocel.objects().map(|o| o.id()).collect();
    /// assert_eq!(ids, ["o1", "o2", "i1"]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn objects(&self) -> Objects<'_> {
        Objects {
            ocel: self,
            keys: self.log.objects.iter(),
        }
    }

    /// Looks up an object by its external ID.
    ///
    /// Returns `None` for an unknown ID. The lookup uses the object ID index.
    /// Events and objects have separate ID namespaces.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let ocel = OCEL::builder().object("o1", "order").build()?;
    ///
    /// assert_eq!(ocel.object("o1").unwrap().otype().name(), "order");
    /// assert!(ocel.object("o2").is_none());
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn object(&self, id: &str) -> Option<Object<'_>> {
        let key = self.log.object_id.find(id)?;
        Some(Object { ocel: self, key })
    }

    /// Returns all activities, in the order they were first mentioned to
    /// the builder.
    ///
    /// An activity is mentioned by [`OCELBuilder::activity`],
    /// [`OCELBuilder::event_field`] and [`OCELBuilder::event`]. A declared
    /// activity is included even if it has no events.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .activity("cancel")
    ///     .event("e1", "pay", Timestamp::from_unix_micros(0))
    ///     .build()?;
    ///
    /// let names: Vec<_> = ocel.activities().map(|a| a.name()).collect();
    /// assert_eq!(names, ["cancel", "pay"]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn activities(&self) -> Activities<'_> {
        Activities {
            ocel: self,
            keys: self.log.activities.iter(),
        }
    }

    /// Looks up an activity by name.
    ///
    /// Returns `None` if the name is absent. A declaration with no instances
    /// still resolves to a handle.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let ocel = OCEL::builder().activity("pay").build()?;
    ///
    /// assert_eq!(ocel.activity("pay").unwrap().events().len(), 0);
    /// assert!(ocel.activity("ship").is_none());
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn activity(&self, name: &str) -> Option<Activity<'_>> {
        let key = self.log.activity_name.find(name)?;
        Some(Activity { ocel: self, key })
    }

    /// Returns all object types, in the order they were first mentioned to
    /// the builder.
    ///
    /// An object type is mentioned by [`OCELBuilder::otype`],
    /// [`OCELBuilder::object_field`] and [`OCELBuilder::object`]. A declared
    /// type is included even if it has no objects.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let ocel = OCEL::builder()
    ///     .object("i1", "item")
    ///     .otype("order")
    ///     .build()?;
    ///
    /// let names: Vec<_> = ocel.otypes().map(|t| t.name()).collect();
    /// assert_eq!(names, ["item", "order"]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn otypes(&self) -> OTypes<'_> {
        OTypes {
            ocel: self,
            keys: self.log.otypes.iter(),
        }
    }

    /// Looks up an object type by name.
    ///
    /// Returns `None` if the name is absent. A declaration with no instances
    /// still resolves to a handle.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::OCEL;
    ///
    /// let ocel = OCEL::builder().object("o1", "order").build()?;
    ///
    /// assert_eq!(ocel.otype("order").unwrap().objects().len(), 1);
    /// assert!(ocel.otype("item").is_none());
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    #[inline]
    pub fn otype(&self, name: &str) -> Option<OType<'_>> {
        let key = self.log.otype_name.find(name)?;
        Some(OType { ocel: self, key })
    }
}

/// The last step of a builder, which opens what it has written.
impl OCELBuilder {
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
        let (dir, findings) = self.write_temporary()?;
        let log = Arc::new(Log::open_temporary(dir)?);
        Ok((OCEL { log }, findings))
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

    /// Writes a persistent log and returns diagnostics for the import report.
    pub(crate) fn write_reporting(self, dir: &Path) -> Result<(OCEL, Findings), BuildError> {
        let findings = self.write_new(dir)?;
        Ok((OCEL::open(dir)?, findings))
    }
}
