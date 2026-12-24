//! Force a finished store to the disk, so that it survives a power failure.

use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::Path;

/// Forces all files below `dir` to the disk, and then their names.
pub(super) fn tree(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            tree(&path)?;
        } else {
            // Windows can only sync a file that is open for writing.
            sync(&File::options().write(true).open(path)?)?;
        }
    }
    names(dir)
}

/// Forces the names of the entries of `dir` to the disk. Without this, a file
/// can be missing after a power failure although its contents were synced.
pub(super) fn names(dir: &Path) -> io::Result<()> {
    // Windows cannot sync directories.
    match cfg!(unix) {
        true => sync(&File::open(dir)?),
        false => Ok(()),
    }
}

/// Some drives, such as network shares, cannot sync. Stores can be written
/// there all the same.
fn sync(file: &File) -> io::Result<()> {
    file.sync_all().or_else(|e| match e.kind() {
        ErrorKind::Unsupported | ErrorKind::InvalidInput => Ok(()),
        // ENOTTY and ENOTSUP, which have no kind of their own.
        _ if cfg!(target_vendor = "apple") && matches!(e.raw_os_error(), Some(25 | 45)) => Ok(()),
        _ => Err(e),
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn every_file_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("events");
        fs::create_dir(&nested).unwrap();
        fs::write(dir.path().join("manifest"), "oceldb").unwrap();
        fs::write(nested.join("time"), [0; 8]).unwrap();
        tree(dir.path()).unwrap();

        // An error shows that this file is not skipped either.
        symlink("missing", nested.join("id")).unwrap();
        assert_eq!(tree(dir.path()).unwrap_err().kind(), ErrorKind::NotFound);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_drive_that_cannot_sync_is_no_error() {
        let dir = tempfile::tempdir().unwrap();
        symlink("/dev/null", dir.path().join("time")).unwrap();
        tree(dir.path()).unwrap();
    }
}
