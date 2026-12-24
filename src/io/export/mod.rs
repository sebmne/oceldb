//! Write an [`OCEL`] to an OCEL 2.0 [exchange file](crate::io).
//!
//! # Round trips
//!
//! Objects, events and their edges follow the log's iteration order.
//! Initial values use the Unix epoch on disk. A dated assignment at that
//! instant has the same representation. Choose the interpretation on import
//! with [`Importer::epoch_is_initial`](crate::io::import::Importer::epoch_is_initial).
//!
//! The formats have different limits. XML 1.0 cannot represent certain
//! control characters. SQLite may lose the sign of floating-point negative
//! zero. JSON encodes non-finite floating-point values as strings.

#[cfg(feature = "json")]
mod json;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "xml")]
mod xml;

use std::io::{self, BufWriter, Write};
use std::path::Path;

use super::Format;
use crate::{EffectiveTime, OCEL, Timestamp};

/// Exports `ocel` using the format selected by the extension of `path`.
///
/// Equivalent to [`OCEL::export`]. The parent directory must exist. The
/// writer replaces the destination only after writing the temporary file
/// succeeds. See the [format table](crate::io) and the
/// [round-trip notes](crate::io::export).
///
/// # Errors
///
/// Returns [`io::ErrorKind::Unsupported`] for unknown or disabled formats.
/// The XML writer returns [`io::ErrorKind::InvalidData`] for text XML 1.0
/// cannot represent. Database, temporary file and replacement failures
/// also propagate as I/O errors.
///
/// # Examples
///
/// An unsupported extension leaves the destination untouched.
///
/// ```
/// use oceldb::io::export::export;
/// use oceldb::OCEL;
///
/// let dir = tempfile::tempdir()?;
/// let path = dir.path().join("orders.csv");
/// let ocel = OCEL::builder().build()?;
/// let error = export(&ocel, &path).expect_err("CSV is unsupported");
/// assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
/// assert!(!path.exists());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
// Without format features every extension is unknown.
#[cfg_attr(
    not(any(feature = "json", feature = "xml", feature = "sqlite")),
    allow(unreachable_code, unused_variables)
)]
pub fn export(ocel: &OCEL, path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    let unknown = || {
        let message = format!("unknown log format: {}", path.display());
        io::Error::new(io::ErrorKind::Unsupported, message)
    };
    let writer = match Format::of(path).ok_or_else(unknown)? {
        #[cfg(feature = "json")]
        Format::Json => Writer::Text(|ocel, out| json::write(ocel, out)),
        #[cfg(feature = "xml")]
        Format::Xml => Writer::Text(|ocel, out| xml::write(ocel, out)),
        #[cfg(feature = "sqlite")]
        Format::Sqlite => Writer::File(sqlite::write),
        // A format whose feature is off.
        #[allow(unreachable_patterns)]
        _ => return Err(unknown()),
    };
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let mut staging = tempfile::Builder::new();
    staging.prefix(".oceldb-export-");
    // Temporary files are private, but this one becomes the export. The umask
    // applies to it like to any new file.
    #[cfg(unix)]
    staging.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    let file = staging.tempfile_in(dir)?;
    let file = match writer {
        Writer::Text(write) => {
            let mut out = BufWriter::new(file);
            write(ocel, &mut out)?;
            out.into_inner().map_err(io::IntoInnerError::into_error)?
        }
        Writer::File(write) => {
            write(ocel, file.path())?;
            file
        }
    };
    file.persist(path).map_err(|e| e.error)?;
    Ok(())
}

/// The time that an exchange file gives for an object value. OCEL 2.0 has no
/// initial values and dates them at the Unix epoch.
fn written(at: EffectiveTime) -> Timestamp {
    match at {
        EffectiveTime::Initial => Timestamp::from_unix_micros(0),
        EffectiveTime::At(time) => time,
    }
}

/// Separates streaming text encoders from writers that need a filesystem path.
// Which variants a build uses depends on its format features.
#[allow(dead_code)]
enum Writer {
    /// To a stream of bytes.
    Text(fn(&OCEL, &mut dyn Write) -> io::Result<()>),
    /// To a file of its own, by path (a database).
    File(fn(&OCEL, &Path) -> io::Result<()>),
}
