//! Import and export OCEL 2.0 exchange files, and import XES.
//!
//! Use [`OCEL::read`](crate::OCEL::read) and [`OCEL::export`](crate::OCEL::export)
//! for exchange files. [`OCEL::importer`](crate::OCEL::importer) lets you
//! configure the import, inspect warnings and keep a native store with
//! [`Importer::import_to`](import::Importer::import_to).
//!
//! # Cargo features
//!
//! Both operations select a format from the last extension, ignoring ASCII
//! case. Each format has a Cargo feature enabled by default.
//!
//! | Feature | Extensions | Representation |
//! |---|---|---|
//! | `json` | `.json`, `.jsonocel` | JSON arrays of declarations and records |
//! | `xml` | `.xml`, `.xmlocel` | XML elements under a `<log>` root |
//! | `xml` | `.xes` | XES, case-centric. [Import](import#case-centric-logs) only |
//! | `sqlite` | `.sqlite`, `.sqlite3`, `.db` | SQLite tables with one attribute table per type |
//!
//! A disabled format behaves like an unknown extension. Enable just the
//! formats you use by disabling default features and selecting the desired
//! features in `Cargo.toml`.
//!
//! # Examples
//!
//! Import a JSON file, keep its store, then export it to SQLite. This
//! example requires the `json` and `sqlite` features.
//!
//! ```
//! # #[cfg(all(feature = "json", feature = "sqlite"))]
//! # {
//! use oceldb::OCEL;
//!
//! let dir = tempfile::tempdir()?;
//! let source = dir.path().join("orders.json");
//! let store = dir.path().join("orders.oceldb");
//! let target = dir.path().join("orders.sqlite");
//!
//! let original = OCEL::builder().object("o1", "order").build()?;
//! original.export(&source)?;
//! let (ocel, report) = OCEL::importer().import_to(&source, &store)?;
//! assert!(report.warnings().is_empty());
//! drop(ocel);
//!
//! let reopened = OCEL::open(&store)?;
//! reopened.export(&target)?;
//! let copy = OCEL::read(&target)?;
//! assert_eq!(copy.objects().len(), 1);
//! # }
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

// Layout of the source, for contributors:
//
//   import/       one reader per format: file -> statements
//   statement.rs  Statement, the language of all readers
//   loader.rs     Loader: checks the statements and builds the log
//   report.rs     what the loader found: Issue, Report and ImportError
//   sections.rs   the passes over a JSON or XML file
//   elements.rs   steps through XML, for OCEL 2.0 XML and XES
//   time.rs       parses timestamps
//   export/       one writer per format: log -> file
//
// A new format needs one file in import/ or export/, an entry in Format and
// a line in the mod.rs next to that file. Readers know neither the builder
// nor the rules. Writers take the records from the OCEL itself, which is
// already checked and typed.

// Without a format feature, the shared parts have no reader or writer.
#![cfg_attr(
    not(any(feature = "json", feature = "xml", feature = "sqlite")),
    allow(dead_code, unused_variables)
)]

#[cfg(feature = "xml")]
mod elements;
pub mod export;
pub mod import;
mod loader;
mod report;
#[cfg(any(feature = "json", feature = "xml"))]
mod sections;
mod statement;
mod time;

use std::path::Path;

/// An exchange format, told from a file's extension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    /// `.json`, `.jsonocel`
    Json,
    /// `.xml`, `.xmlocel`
    Xml,
    /// `.xes`, which can only be read.
    Xes,
    /// `.sqlite`, `.sqlite3`, `.db`
    Sqlite,
}

impl Format {
    /// The format of `path`, by its extension in any case, or `None`.
    fn of(path: &Path) -> Option<Self> {
        let extension = path.extension()?.to_str()?.to_ascii_lowercase();
        match extension.as_str() {
            "json" | "jsonocel" => Some(Self::Json),
            "xml" | "xmlocel" => Some(Self::Xml),
            "xes" => Some(Self::Xes),
            "sqlite" | "sqlite3" | "db" => Some(Self::Sqlite),
            _ => None,
        }
    }
}

/// An SQL identifier, quoted.
#[cfg(feature = "sqlite")]
fn sql_quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
