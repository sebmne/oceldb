//! Build a log from an OCEL 2.0 or XES [exchange file](crate::io).
//!
//! [`OCEL::read`] returns just the log. For a [`Report`] alongside the log,
//! use [`OCEL::importer`] and call [`Importer::import`] for a temporary
//! store or [`Importer::import_to`] for a persistent one.
//!
//! All readers apply the same rules to declarations, values and references.
//! [`Issue::rejects`] distinguishes failures from warnings. A successful
//! import can still report corrections, precision loss or repeated records.
//! See `docs/api.md` in the repository for the complete policy.
//!
//! # Case-centric logs
//!
//! An XES log becomes an object-centric one. Every case is an object of type
//! `case`, or of the type set with [`Importer::case_type`], and the values of its attributes are initial values. The people,
//! roles and groups in `org:resource`, `org:role` and `org:group` become
//! objects of type `resource`, `role` and `group`. Each event is linked to
//! its case and to these objects, and keeps all other attributes.
//!
//! ```
//! # #[cfg(feature = "xml")]
//! # {
//! use oceldb::{EffectiveTime, OCEL, Value};
//!
//! let dir = tempfile::tempdir()?;
//! let path = dir.path().join("loans.xes");
//! std::fs::write(&path, r#"<log>
//!   <trace>
//!     <string key="concept:name" value="loan 7"/>
//!     <int key="amount" value="5000"/>
//!     <event>
//!       <string key="concept:name" value="approve"/>
//!       <date key="time:timestamp" value="2024-01-09T15:00:00Z"/>
//!       <string key="org:resource" value="Ana"/>
//!     </event>
//!   </trace>
//! </log>"#)?;
//!
//! let ocel = OCEL::read(&path)?;
//! let loan = ocel.object("loan 7").unwrap();
//! assert_eq!(loan.otype().name(), "case");
//! let amount = loan.history("amount")?.next();
//! assert_eq!(amount, Some((EffectiveTime::Initial, Value::Integer(5000))));
//!
//! let approval = loan.links().next().unwrap().event();
//! assert_eq!(approval.activity().name(), "approve");
//! let people = approval.links().map(|link| link.object());
//! assert!(people.into_iter().any(|o| o.id() == "resource:Ana"));
//! # }
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#[cfg(feature = "json")]
mod json;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "xml")]
mod xes;
#[cfg(feature = "xml")]
mod xml;

use std::path::Path;

use super::Format;
use super::loader::Loader;
pub use super::report::{ImportError, Issue, Report, Warning};
use crate::OCEL;
#[cfg(any(feature = "json", feature = "xml"))]
use crate::store::Mapped;

/// Configures how OCEL 2.0 and XES files become [`OCEL`] logs.
///
/// Reuse an importer across files. Each import starts with an empty builder
/// and a fresh [`Report`]. The [file extension](crate::io) determines the reader.
///
/// Keep the input file unchanged throughout the call. JSON and XML files are
/// mapped, not loaded, so they may be larger than memory. They are read a
/// second time if records precede the declarations. SQLite imports read
/// tables from a read-only connection.
///
/// # Examples
///
/// Apply the same settings to multiple files. Each report belongs to one
/// file. This example uses the `json` feature.
///
/// ```
/// # #[cfg(feature = "json")]
/// # {
/// use oceldb::OCEL;
///
/// let dir = tempfile::tempdir()?;
/// let importer = OCEL::importer().epoch_is_initial(false);
/// for id in ["o1", "o2"] {
///     let path = dir.path().join(format!("{id}.json"));
///     OCEL::builder().object(id, "order").build()?.export(&path)?;
///     let (ocel, report) = importer.import(&path)?;
///     assert!(ocel.object(id).is_some());
///     assert!(report.warnings().is_empty());
/// }
/// # }
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
pub struct Importer {
    memory: Option<usize>,
    epoch_is_initial: bool,
    skip_invalid: bool,
    // Only the XES reader uses it.
    #[cfg_attr(not(feature = "xml"), allow(dead_code))]
    case_type: String,
}

impl Importer {
    /// An importer with the default settings, for [`OCEL::importer`].
    pub(crate) fn new() -> Self {
        Self {
            memory: None,
            epoch_is_initial: true,
            skip_invalid: false,
            case_type: "case".to_owned(),
        }
    }

    /// Sets the builder's buffering budget in bytes for each import.
    ///
    /// The default is 1 GiB and the minimum is 1 MiB. The budget governs
    /// sorting and spilling. Catalogues, parser buffers, mapped pages and
    /// database caches can consume additional memory. See
    /// [`OCELBuilder::memory_limit`](crate::OCELBuilder::memory_limit).
    pub fn memory_limit(mut self, bytes: usize) -> Self {
        self.memory = Some(bytes);
        self
    }

    /// Controls the interpretation of object assignments at the Unix epoch.
    ///
    /// By default, an assignment at `1970-01-01T00:00:00Z` becomes
    /// [`EffectiveTime::Initial`](crate::EffectiveTime::Initial). Pass `false`
    /// to treat it as a dated change, leaving earlier instants unaffected.
    /// The setting has no effect on event timestamps or time-valued fields.
    ///
    /// An exchange file cannot distinguish an initial assignment encoded at
    /// the epoch from a change at that exact instant.
    pub fn epoch_is_initial(mut self, yes: bool) -> Self {
        self.epoch_is_initial = yes;
        self
    }

    /// Skips invalid parts of a file instead of rejecting all of it.
    ///
    /// By default, the first issue that [rejects](Issue::rejects) ends the
    /// import. Pass `true` to leave out the smallest part that is invalid,
    /// such as a link to a missing object. The [`Report`] counts what was
    /// left out under the same issue. An event or object is left out together
    /// with its values and relationships, which are not counted again. If
    /// parts exclude each other, such as two events with the same ID, the
    /// first valid one in the file stays.
    ///
    /// A file that cannot be read in its format as a whole is still rejected,
    /// for example if its JSON ends early. The IDs of all records stay in
    /// memory during the import, beyond the [memory limit](Self::memory_limit).
    ///
    /// # Examples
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
    ///     "objectTypes": [], "eventTypes": [{"name": "pay"}], "objects": [],
    ///     "events": [{"id": "e1", "type": "pay", "time": "2024-01-09T15:00:00Z",
    ///                 "relationships": [{"objectId": "missing"}]}]
    /// }"#)?;
    /// assert!(OCEL::read(&path).is_err());
    ///
    /// let (ocel, report) = OCEL::importer().skip_invalid(true).import(&path)?;
    /// assert_eq!(ocel.event("e1").unwrap().links().len(), 0);
    /// assert_eq!(report.count(Issue::DanglingReference), 1);
    /// # }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn skip_invalid(mut self, yes: bool) -> Self {
        self.skip_invalid = yes;
        self
    }

    /// Sets the object type that the cases of an XES log get.
    ///
    /// The default is `case`. Links from events to their case carry the same
    /// name as their qualifier. The setting has no effect on other formats.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "xml")]
    /// # {
    /// use oceldb::OCEL;
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("loans.xes");
    /// std::fs::write(&path, r#"<log>
    ///   <trace><string key="concept:name" value="7"/></trace>
    /// </log>"#)?;
    ///
    /// let (ocel, _) = OCEL::importer().case_type("loan").import(&path)?;
    /// assert_eq!(ocel.object("7").unwrap().otype().name(), "loan");
    /// # }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn case_type(mut self, name: &str) -> Self {
        self.case_type = name.to_owned();
        self
    }

    /// Reads an exchange file into a temporary log and returns its warnings.
    ///
    /// The temporary store is removed when the last log handle is dropped.
    /// Use [`Self::import_to`] to retain it across sessions.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::UnknownFormat`] for an unrecognized or disabled
    /// extension, [`ImportError::Rejected`] for syntax or validation failures,
    /// and [`ImportError::Io`] for file and store I/O failures. The SQLite
    /// reader reports database errors as [`Issue::Syntax`].
    pub fn import(&self, path: impl AsRef<Path>) -> Result<(OCEL, Report), ImportError> {
        self.read(path.as_ref())?.finish()
    }

    /// Imports `path` into a new store directory and opens the resulting log.
    ///
    /// The parent of `dir` must exist. After a successful import the store
    /// remains available to [`OCEL::open`]. See [`crate::io`] for an example.
    ///
    /// # Errors
    ///
    /// Returns the errors described by [`Self::import`]. An existing target
    /// directory or failure to publish the store produces [`ImportError::Io`].
    /// A rejected log leaves no new store at `dir`. If reopening fails after
    /// publication, the completed store may already exist.
    pub fn import_to(
        &self,
        path: impl AsRef<Path>,
        dir: impl AsRef<Path>,
    ) -> Result<(OCEL, Report), ImportError> {
        self.read(path.as_ref())?.finish_in(dir.as_ref())
    }

    /// Has the reader of the format pass the content of `path` to a new loader.
    // Without format features every extension is unknown.
    #[cfg_attr(
        not(any(feature = "json", feature = "xml", feature = "sqlite")),
        allow(unreachable_code, unused_mut)
    )]
    fn read(&self, path: &Path) -> Result<Loader, ImportError> {
        let mut builder = OCEL::builder();
        if let Some(bytes) = self.memory {
            builder = builder.memory_limit(bytes);
        }
        let mut loader = Loader::new(builder, self.epoch_is_initial, self.skip_invalid);
        let unknown = || ImportError::UnknownFormat(path.display().to_string());
        match Format::of(path).ok_or_else(unknown)? {
            #[cfg(feature = "json")]
            Format::Json => json::read(&Mapped::<u8>::open(path)?, &mut loader)?,
            #[cfg(feature = "xml")]
            Format::Xml => xml::read(&Mapped::<u8>::open(path)?, &mut loader)?,
            #[cfg(feature = "xml")]
            Format::Xes => {
                let bytes = Mapped::<u8>::open(path)?;
                xes::read(&bytes, &self.case_type, &mut loader)?;
            }
            #[cfg(feature = "sqlite")]
            Format::Sqlite => sqlite::read(path, &mut loader)?,
            // A format whose feature is off.
            #[allow(unreachable_patterns)]
            _ => return Err(unknown()),
        }
        Ok(loader)
    }
}
