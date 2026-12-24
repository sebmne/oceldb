//! The files of a log and the only code that writes them.
//!
//! A log is a directory of flat columns, which are mapped into memory. This
//! module knows how a file is laid out and nothing about what is in it. The
//! [`Log`](crate::algebra::Log) opens the files as sets and functions, and
//! everything else asks the log.
//!
//! `docs/storage.md` specifies the files, their order and the reasons for
//! both. A change of the format changes [`MANIFEST`] and that document.
//!
//! | File        | Role                                              |
//! |-------------|---------------------------------------------------|
//! | `disk.rs`   | mapped files and all `unsafe` operations          |
//! | `column.rs` | `Column<T>` and `Strings`                         |
//! | `values.rs` | `Values`: one column per data type                |
//! | `index.rs`  | `NameIndex`: finds a name                         |
//! | `build/`    | `Input`: the only code that writes a log          |

mod build;
mod column;
mod disk;
mod index;
mod values;

use std::fs;
use std::io;
use std::path::Path;

pub use build::BuildError;
pub(crate) use build::{Findings, Input};
pub(crate) use column::{Column, Strings, invalid};
#[cfg(any(feature = "json", feature = "xml"))]
pub(crate) use disk::Mapped;
pub(crate) use index::NameIndex;
pub(crate) use values::Values;

/// Identifies the complete native format, including index probe rules.
///
/// Change the version when a reader would interpret any existing column
/// differently, even if widths and filenames stay the same.
const MANIFEST: &str = "oceldb 3\n";

/// Enables cross-column checks and UTF-8 validation with debug assertions.
///
/// All builds check the manifest and structural constraints such as file
/// alignment, matching column lengths and field type tags. Other invariants
/// depend on the writer and on file immutability. See [`disk`].
pub(crate) const VERIFY: bool = cfg!(debug_assertions);

/// Marks an absent optional position, such as a link without qualifier.
pub(crate) const NONE: u32 = u32::MAX;

/// Refuses a directory that is no log of this format.
pub(crate) fn check_format(dir: &Path) -> io::Result<()> {
    let manifest = dir.join("manifest");
    match fs::read_to_string(&manifest)? == MANIFEST {
        true => Ok(()),
        false => Err(invalid(
            &manifest,
            "not an oceldb store of format version 3",
        )),
    }
}
