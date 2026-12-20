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

// Without a format feature, the shared parts have no reader or writer.
#![cfg_attr(
    not(any(feature = "json", feature = "xml", feature = "sqlite")),
    allow(dead_code, unused_variables)
)]

pub mod export;
pub mod import;
pub(crate) mod time;

use std::path::Path;

use crate::DataType;

/// An exchange format, told from a file's extension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Format {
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
    pub(crate) fn of(path: &Path) -> Option<Self> {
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

/// The OCEL 2.0 name of a data type.
pub(crate) fn data_type_name(t: DataType) -> &'static str {
    match t {
        DataType::String => "string",
        DataType::Integer => "integer",
        DataType::Float => "float",
        DataType::Boolean => "boolean",
        DataType::Time => "time",
    }
}

/// The data type of an OCEL 2.0 name.
pub(crate) fn data_type_of(name: &str) -> Option<DataType> {
    [
        DataType::String,
        DataType::Integer,
        DataType::Float,
        DataType::Boolean,
        DataType::Time,
    ]
    .into_iter()
    .find(|&t| data_type_name(t) == name)
}

/// An SQL identifier, quoted.
#[cfg(feature = "sqlite")]
pub(crate) fn sql_quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
