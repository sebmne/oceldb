//! Address stored values by their source position.
//!
//! A fixed-width column occupies one file. A string column uses one file
//! for byte offsets and another for concatenated UTF-8. Both provide
//! borrowed reads backed by [`super::disk`].

use std::fs;
use std::io;
use std::path::Path;

use bytemuck::Pod;

use super::disk::{Mapped, StrColumn};

/// A column of fixed-width values, read in place from a mapped file.
pub(crate) struct Column<T> {
    values: Mapped<T>,
}

impl<T: Pod> Column<T> {
    /// Writes a contiguous slice as fixed-width elements in native byte order.
    pub(crate) fn write(path: &Path, values: &[T]) -> io::Result<()> {
        fs::write(path, bytemuck::cast_slice::<T, u8>(values))
    }

    /// Maps a fixed-width column, rejecting invalid alignment or a partial element.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            values: Mapped::open(path)?,
        })
    }

    /// Exposes the column in storage order for scans and range queries.
    #[inline]
    pub(crate) fn as_slice(&self) -> &[T] {
        self.values.as_slice()
    }

    /// Reads a value by its zero-based position.
    ///
    /// # Panics
    ///
    /// Panics if the position is outside this column.
    #[inline]
    pub(crate) fn get(&self, i: u32) -> T {
        self.as_slice()[i as usize]
    }

    /// Returns the element count derived from the mapped byte length.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.as_slice().len()
    }
}

/// A column of strings: byte offsets into one shared text file.
pub(crate) struct Strings {
    column: StrColumn,
}

impl Strings {
    /// Writes a small catalogue, including the final offset for empty inputs.
    pub(crate) fn write<'s>(
        dir: &Path,
        name: &str,
        values: impl IntoIterator<Item = &'s str>,
    ) -> io::Result<()> {
        let mut offsets = vec![0u64];
        let mut bytes = Vec::new();
        for value in values {
            bytes.extend_from_slice(value.as_bytes());
            offsets.push(bytes.len() as u64);
        }
        Column::write(&dir.join(format!("{name}.offsets")), &offsets)?;
        fs::write(dir.join(format!("{name}.bytes")), bytes)
    }

    /// Maps both files of a named string column relative to the same directory.
    pub(crate) fn open(dir: &Path, name: &str) -> io::Result<Self> {
        let offsets = dir.join(format!("{name}.offsets"));
        let text = dir.join(format!("{name}.bytes"));
        Ok(Self {
            column: StrColumn::open(&offsets, &text)?,
        })
    }

    /// Borrows the string at a zero-based position without allocating.
    ///
    /// # Panics
    ///
    /// Panics if the position is outside this column.
    #[inline]
    pub(crate) fn get(&self, i: u32) -> &str {
        self.column.get(i)
    }

    /// Returns the string count, excluding the terminal offset.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.column.len()
    }
}

/// Creates an invalid-data error that identifies the offending file or directory.
pub(crate) fn invalid(path: &Path, why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}: {why}", path.display()),
    )
}
