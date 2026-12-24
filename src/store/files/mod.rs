//! The files of a log: how they are laid out, opened, checked and written.
//!
//! `docs/storage.md` specifies the files, their order and the reasons for
//! both. A change of the format changes [`MANIFEST`] and that document.
//!
//! | File        | Role                                             |
//! |-------------|--------------------------------------------------|
//! | `open.rs`   | fills each table from its files                  |
//! | `check.rs`  | checks of all contents in debug builds           |
//! | `build/`    | `Input`: the only code that writes a log         |

mod build;
mod check;
mod open;

use std::io;
use std::path::Path;

pub use build::BuildError;
pub(crate) use build::{Findings, Input};

/// Identifies the complete native format, including index probe rules.
///
/// Change the version when a reader would interpret any existing column
/// differently, even if widths and filenames stay the same.
const MANIFEST: &str = "oceldb 3\n";

/// Enables cross-column checks and UTF-8 validation with debug assertions.
///
/// All builds check the manifest and structural constraints such as file
/// alignment, matching column lengths and field type tags. Other invariants
/// depend on the writer and on file immutability. See [`mapped`](super::mapped).
pub(super) const VERIFY: bool = cfg!(debug_assertions);

/// Creates an invalid-data error that identifies the offending file or directory.
pub(super) fn invalid(path: &Path, why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}: {why}", path.display()),
    )
}
