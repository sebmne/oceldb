//! Write the files of a log from unordered records.
//!
//! [`input`] records the insertion sequence before spilling any rows.
//! [`catalog`] keeps declarations and qualifiers resident. [`rows`] defines
//! the fixed-width keys used by [`external`] for sorting. [`mod@write`] resolves
//! references and emits forward columns and reverse indexes. [`findings`]
//! collects diagnostics for importers without changing which rows are kept.
//!
//! The [`OCELBuilder`](crate::OCELBuilder) fills the [`Input`]. On success
//! it gets a temporary directory, or the staging directory is renamed to the
//! requested persistent path. Only the latter is forced to the disk, by
//! [`mod@sync`].

mod catalog;
mod error;
mod external;
mod findings;
mod input;
mod rows;
mod sync;
mod write;

use std::fs;
use std::io;
use std::path::Path;

use tempfile::TempDir;

pub use error::BuildError;
pub(crate) use findings::Findings;
pub(crate) use input::Input;

impl Input {
    /// Writes a store to a directory that is deleted when it is dropped.
    pub(crate) fn write_temporary(self) -> Result<(TempDir, Findings), BuildError> {
        let dir = tempfile::Builder::new().prefix("oceldb-").tempdir()?;
        let findings = write::write(self, dir.path())?;
        Ok((dir, findings))
    }

    /// Writes a store to a new directory, or leaves nothing there.
    pub(crate) fn write_new(self, dir: &Path) -> Result<Findings, BuildError> {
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
        let mut staging = tempfile::Builder::new();
        staging.prefix(".oceldb-write-");
        // Temporary directories are private, but this one becomes the store.
        // The umask applies to it like to any new directory.
        #[cfg(unix)]
        staging.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o777));
        let temp = staging.tempdir_in(parent)?;
        let findings = write::write(self, temp.path())?;
        // First the contents, then the name. After a power failure, the store
        // is either complete or missing.
        sync::tree(temp.path())?;
        fs::rename(temp.path(), dir)?;
        // Renamed away: nothing left for `temp` to remove.
        let _ = temp.keep();
        sync::names(parent)?;
        Ok(findings)
    }
}
