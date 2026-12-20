//! Build a log from an OCEL 2.0 or XES [exchange file](crate::io).
//!
//! [`OCEL::read`] returns just the log. For a [`Report`] alongside the log,
//! use [`OCEL::importer`] and call [`Importer::import`] for a temporary
//! store or [`Importer::import_to`] for a persistent one.
//!
//! All readers apply the same rules to declarations, values and references.
//! [`Issue::rejects`] distinguishes failures from warnings. A successful
//! import can still report corrections, precision loss or repeated records.
//! See `docs/import.md` in the repository for the complete policy.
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

#[cfg(feature = "xml")]
mod elements;
#[cfg(feature = "json")]
mod json;
mod report;
mod rules;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "xml")]
mod xes;
#[cfg(feature = "xml")]
mod xml;

use std::path::Path;

pub use report::{ImportError, Issue, Report, Warning};
use rules::Rules;

use super::Format;
use crate::{OCEL, OCELBuilder};

/// Configures how OCEL 2.0 and XES files become [`OCEL`] logs.
///
/// Reuse an importer across files. Each import starts with an empty builder
/// and a fresh [`Report`]. The [file extension](crate::io) determines the reader.
///
/// Keep the input file unchanged throughout the call. JSON and XML readers
/// map the input and may revisit it when records precede declarations.
/// SQLite imports read tables from a read-only connection.
///
/// # Section order in JSON and XML
///
/// Place both type lists before the objects and events.
/// If one record section precedes the declarations and the other follows
/// them, the current reader visits the later section twice. This can
/// produce [`Issue::DuplicateId`] even when all IDs in the file are unique.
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
    // Only the XES reader uses it.
    #[cfg_attr(not(feature = "xml"), allow(dead_code))]
    case_type: String,
}

impl Default for Importer {
    fn default() -> Self {
        Self::new()
    }
}

impl Importer {
    /// Returns an importer with the default settings.
    ///
    /// Equivalent to [`Self::default`].
    pub fn new() -> Self {
        Self {
            memory: None,
            epoch_is_initial: true,
            case_type: "case".to_owned(),
        }
    }

    /// Sets the builder's buffering budget in bytes for each import.
    ///
    /// The default is 1 GiB and the minimum is 1 MiB. The budget governs
    /// sorting and spilling. Catalogues, parser buffers, mapped pages and
    /// database caches can consume additional memory. See
    /// [`OCELBuilder::memory_limit`].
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
        let (builder, mut report) = self.read(path.as_ref())?;
        let (ocel, findings) = builder.build_reporting()?;
        report.add_findings(findings);
        Ok((ocel, report))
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
        let (builder, mut report) = self.read(path.as_ref())?;
        let (ocel, findings) = builder.write_reporting(dir.as_ref())?;
        report.add_findings(findings);
        Ok((ocel, report))
    }

    /// Dispatches an enabled reader and returns its pending build and local warnings.
    ///
    /// Cross-record checks run when the caller finalizes the builder.
    // Without format features every extension is unknown.
    #[cfg_attr(
        not(any(feature = "json", feature = "xml", feature = "sqlite")),
        allow(unreachable_code, unused_mut)
    )]
    fn read(&self, path: &Path) -> Result<(OCELBuilder, Report), ImportError> {
        let mut builder = OCEL::builder();
        if let Some(bytes) = self.memory {
            builder = builder.memory_limit(bytes);
        }
        let mut rules = Rules::new(builder, self.epoch_is_initial);
        let unknown = || ImportError::UnknownFormat(path.display().to_string());
        match Format::of(path).ok_or_else(unknown)? {
            #[cfg(feature = "json")]
            Format::Json => json::read_file(path, &mut rules)?,
            #[cfg(feature = "xml")]
            Format::Xml => xml::read_file(path, &mut rules)?,
            #[cfg(feature = "xml")]
            Format::Xes => xes::read_file(path, &self.case_type, &mut rules)?,
            #[cfg(feature = "sqlite")]
            Format::Sqlite => sqlite::read_file(path, &mut rules)?,
            // A format whose feature is off.
            #[allow(unreachable_patterns)]
            _ => return Err(unknown()),
        }
        Ok(rules.finish())
    }
}
