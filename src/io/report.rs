//! What an import found: [`Issue`], [`Report`] and [`ImportError`].

use std::fmt;
use std::io;
use std::result;

use crate::builder::{BuildError, Findings};

/// A classification shared by import errors and warnings.
///
/// Use [`Self::code`] for a stable machine-readable label and [`Self::rejects`]
/// to check whether an issue prevents a log from being built, unless
/// [`Importer::skip_invalid`](super::import::Importer::skip_invalid) is set.
/// The enum is non-exhaustive so callers can handle new classifications.
///
/// # Examples
///
/// ```
/// use oceldb::io::import::Issue;
///
/// assert_eq!(Issue::DanglingReference.code(), "dangling-reference");
/// assert!(Issue::DanglingReference.rejects());
/// assert!(!Issue::DuplicateRelationship.rejects());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Issue {
    /// The file is not valid in its format, or a mandatory part is missing.
    Syntax,
    /// Two events, or two objects, have the same ID.
    DuplicateId,
    /// A link, relation or value names an event or object that does not
    /// exist.
    DanglingReference,
    /// A value for an attribute its type does not declare.
    UndeclaredAttribute,
    /// A value that cannot be read as its attribute's declared type.
    ValueType,
    /// An event with two values for one attribute.
    DuplicateEventValue,
    /// An attribute declared twice on one type with different data types.
    ConflictingDeclaration,
    /// An attribute declared with a data type OCEL 2.0 does not define.
    UnknownDataType,
    /// A timestamp that cannot be read.
    Time,
    /// More records of one kind than fit in 32-bit positions.
    Capacity,
    /// An event or object of a type that is not declared. The type is
    /// declared, without attributes.
    UndeclaredType,
    /// A timestamp without time zone. It is read as UTC.
    LocalTime,
    /// A timestamp finer than a microsecond. It is cut to microseconds.
    SubMicrosecond,
    /// An object value without a time. It is read as an initial value.
    MissingTime,
    /// A type, or an attribute of a type, declared twice compatibly. The
    /// declarations are merged.
    DuplicateDeclaration,
    /// Content the format does not define. It is ignored.
    UnknownContent,
    /// An event and an object with the same ID, which the specification
    /// forbids. Both are kept.
    SharedId,
    /// A link or relation that repeats another with the same ends and
    /// qualifier. Both are kept, as recorded.
    DuplicateRelationship,
    /// Two different values for one object attribute at the same time.
    /// Both are kept. The last assignment read takes effect at that time.
    SameTimeConflict,
    /// An XES case without a name, or an object whose ID is already taken.
    /// It gets an ID of its own. A name stays in `concept:name`.
    GeneratedId,
    /// An XES attribute with different types on events with the same
    /// activity, or on different cases. Integers and floats are read as
    /// floats, everything else as text.
    MixedType,
    /// Content of an XES log that OCEL has no place for. It is ignored.
    UnsupportedContent,
}

impl Issue {
    /// Returns the issue's code, as used in `docs/api.md`.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Syntax => "syntax",
            Self::DuplicateId => "duplicate-id",
            Self::DanglingReference => "dangling-reference",
            Self::UndeclaredAttribute => "undeclared-attribute",
            Self::ValueType => "value-type",
            Self::DuplicateEventValue => "duplicate-event-value",
            Self::ConflictingDeclaration => "conflicting-declaration",
            Self::UnknownDataType => "unknown-data-type",
            Self::Time => "time",
            Self::Capacity => "capacity",
            Self::UndeclaredType => "undeclared-type",
            Self::LocalTime => "local-time",
            Self::SubMicrosecond => "sub-microsecond",
            Self::MissingTime => "missing-time",
            Self::DuplicateDeclaration => "duplicate-declaration",
            Self::UnknownContent => "unknown-content",
            Self::SharedId => "shared-id",
            Self::DuplicateRelationship => "duplicate-relationship",
            Self::SameTimeConflict => "same-time-conflict",
            Self::GeneratedId => "generated-id",
            Self::MixedType => "mixed-type",
            Self::UnsupportedContent => "unsupported-content",
        }
    }

    /// Returns `true` if the issue rejects the import, `false` if it is a
    /// warning.
    ///
    /// With [`Importer::skip_invalid`](super::import::Importer::skip_invalid),
    /// a report can also contain issues for which this is `true`. They count
    /// what the importer has skipped.
    pub const fn rejects(self) -> bool {
        !matches!(
            self,
            Self::UndeclaredType
                | Self::LocalTime
                | Self::SubMicrosecond
                | Self::MissingTime
                | Self::DuplicateDeclaration
                | Self::UnknownContent
                | Self::SharedId
                | Self::DuplicateRelationship
                | Self::SameTimeConflict
                | Self::GeneratedId
                | Self::MixedType
                | Self::UnsupportedContent
        )
    }
}

impl fmt::Display for Issue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// Warnings collected during one successful import.
///
/// Each [`Issue`] has at most one [`Warning`]. Counts cover all occurrences
/// even when the list of examples is truncated. See [`Importer`](super::import::Importer)
/// for an example that inspects the report.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    warnings: Vec<Warning>,
}

/// A count and a bounded sample of occurrences for one [`Issue`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Warning {
    /// The condition that triggered the warning.
    pub issue: Issue,
    /// Total occurrences, including any omitted from [`Self::examples`].
    pub count: u64,
    /// Descriptions of up to the first three occurrences.
    pub examples: Vec<String>,
}

/// Examples kept per warning.
const EXAMPLES: usize = 3;

impl Report {
    /// Returns the warnings, ordered by issue.
    pub fn warnings(&self) -> &[Warning] {
        &self.warnings
    }

    /// Returns the number of occurrences, or zero if the issue was absent.
    pub fn count(&self, issue: Issue) -> u64 {
        self.warnings
            .iter()
            .find(|w| w.issue == issue)
            .map_or(0, |w| w.count)
    }

    /// Adds what the builder found.
    pub(super) fn add_findings(&mut self, findings: Findings) {
        let kinds = [
            (Issue::DanglingReference, findings.dangling),
            (Issue::DuplicateEventValue, findings.duplicate_values),
            (Issue::SharedId, findings.shared_ids),
            (Issue::DuplicateRelationship, findings.duplicate_edges),
            (Issue::SameTimeConflict, findings.conflicts),
        ];
        for (issue, found) in kinds {
            if found.count == 0 {
                continue;
            }
            let warning = self.entry(issue);
            warning.count += found.count;
            let room = EXAMPLES.saturating_sub(warning.examples.len());
            warning
                .examples
                .extend(found.examples.into_iter().take(room));
        }
    }

    /// Counts a warning and formats `example` only while the sample has room.
    pub(super) fn warn(&mut self, issue: Issue, example: impl FnOnce() -> String) {
        let warning = self.entry(issue);
        warning.count += 1;
        if warning.examples.len() < EXAMPLES {
            warning.examples.push(example());
        }
    }

    /// The warning for `issue`, added if there is none yet.
    fn entry(&mut self, issue: Issue) -> &mut Warning {
        let i = match self.warnings.binary_search_by_key(&issue, |w| w.issue) {
            Ok(i) => i,
            Err(i) => {
                let warning = Warning {
                    issue,
                    count: 0,
                    examples: Vec::new(),
                };
                self.warnings.insert(i, warning);
                i
            }
        };
        &mut self.warnings[i]
    }
}

/// A failure to select a reader, accept the input or build a store.
///
/// Use [`Self::issue`] to classify a rejection without parsing the error
/// message. A successful import reports non-fatal issues in [`Report`].
#[derive(Debug)]
#[non_exhaustive]
pub enum ImportError {
    /// A validation rule rejected the input before a store could be published.
    Rejected {
        /// The validation rule that failed.
        issue: Issue,
        /// A description of the offending input and its context.
        detail: String,
    },
    /// The input path has an unknown extension or its format feature is disabled.
    UnknownFormat(String),
    /// Reading the file or writing the store failed.
    Io(io::Error),
}

impl ImportError {
    /// Preserves the issue code and context when rejecting an input record.
    pub(super) fn rejected(issue: Issue, detail: impl Into<String>) -> Self {
        Self::Rejected {
            issue,
            detail: detail.into(),
        }
    }

    /// The input is not valid in its format.
    // Without a format feature there is no reader to report it.
    #[allow(dead_code)]
    pub(super) fn syntax(detail: impl fmt::Display) -> Self {
        Self::rejected(Issue::Syntax, detail.to_string())
    }

    /// Returns the validation issue for [`Self::Rejected`].
    ///
    /// Returns `None` for an unsupported format or an I/O failure.
    ///
    /// # Examples
    ///
    /// Classify malformed JSON with the `json` feature.
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # {
    /// use oceldb::OCEL;
    /// use oceldb::io::import::Issue;
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("broken.json");
    /// std::fs::write(&path, "{")?;
    /// let error = OCEL::importer().import(&path).expect_err("incomplete JSON");
    /// assert_eq!(error.issue(), Some(Issue::Syntax));
    /// # }
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub fn issue(&self) -> Option<Issue> {
        match self {
            Self::Rejected { issue, .. } => Some(*issue),
            _ => None,
        }
    }
}

/// The result of every step of an import.
pub(super) type Result<T = ()> = result::Result<T, ImportError>;

impl From<io::Error> for ImportError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<BuildError> for ImportError {
    fn from(error: BuildError) -> Self {
        let issue = match &error {
            BuildError::DuplicateId(_) => Issue::DuplicateId,
            BuildError::UnknownId(_) => Issue::DanglingReference,
            BuildError::UnknownField(_) => Issue::UndeclaredAttribute,
            BuildError::TypeMismatch(_) => Issue::ValueType,
            BuildError::DuplicateValue(..) => Issue::DuplicateEventValue,
            BuildError::CapacityExceeded => Issue::Capacity,
            BuildError::Io(_) => {
                return match error {
                    BuildError::Io(error) => Self::Io(error),
                    error => Self::Io(io::Error::other(error.to_string())),
                };
            }
        };
        Self::rejected(issue, error.to_string())
    }
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected { issue, detail } => write!(f, "rejected ({issue}): {detail}"),
            Self::UnknownFormat(name) => write!(f, "unknown log format: {name}"),
            Self::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ImportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            // Displayed as the I/O error itself, so its cause is next.
            Self::Io(error) => error.source(),
            _ => None,
        }
    }
}
