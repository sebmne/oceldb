//! Map files as borrowed slices and keep their storage alive.
//!
//! This module contains the crate's unsafe operations. [`Mapped`] owns the
//! mapping, checks alignment and element width once, and lends slices tied
//! to its lifetime. [`StrColumn`] interprets offsets into a second mapping.
//!
//! # Required invariants
//!
//! - File contents and length must stay fixed for the mapping's lifetime.
//!   This applies to exchange files during import, intermediate files while
//!   the builder reads them and persistent columns until the last log closes.
//!   See the [mapping safety contract](https://docs.rs/memmap2/latest/memmap2/struct.Mmap.html#safety).
//! - A typed column contains plain data with no invalid bit patterns.
//!   Empty columns use an aligned dangling pointer and a length of zero.
//! - Text offsets form a nondecreasing sequence of UTF-8 boundaries. The
//!   first offset is zero and the sentinel equals the byte length.
//!
//! The writer closes or flushes each output before reading it. A manifest
//! does not authenticate files. External modifications are outside the
//! checks performed here, even when [`super::VERIFY`] is enabled.

#![allow(unsafe_code)]

use std::fs::File;
use std::io;
use std::marker::PhantomData;
use std::path::Path;
use std::ptr::NonNull;

use bytemuck::Pod;
use memmap2::Mmap;

use super::column::invalid;

/// A file of fixed-width values, mapped into memory. The operating system
/// loads pages when they are read and may drop them again under memory
/// pressure, so a log can be larger than RAM.
///
/// [`Self::open`] checks size and alignment once. Subsequent reads
/// access the mapped slice directly.
pub(crate) struct Mapped<T> {
    ptr: NonNull<T>,
    len: usize,
    /// Keeps the mapping alive as long as `ptr` is used.
    _map: Option<Mmap>,
    value: PhantomData<T>,
}

// SAFETY: the mapping is read-only and owned by this value, like a Box<[T]>.
unsafe impl<T: Sync> Send for Mapped<T> {}
// SAFETY: as above; shared access only reads.
unsafe impl<T: Sync> Sync for Mapped<T> {}

impl<T: Pod> Mapped<T> {
    /// Maps a read-only file and checks that its bytes form whole `T` elements.
    ///
    /// An empty file needs no mapping. For other files, a failed slice cast
    /// is reported as invalid data with the path of the offending column.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        // An empty file cannot be mapped on every platform.
        if file.metadata()?.len() == 0 {
            return Ok(Self {
                ptr: NonNull::dangling(),
                len: 0,
                _map: None,
                value: PhantomData,
            });
        }
        // SAFETY: all callers require the file to remain unchanged while
        // mapped. Imports borrow a stable source during parsing. Stores
        // and completed spill files are read only after writing finishes.
        // This assumes external writers respect the same lifetime.
        let map = unsafe { Mmap::map(&file)? };
        let values: &[T] = bytemuck::try_cast_slice(&map[..])
            .map_err(|_| invalid(path, "size or alignment does not fit the column type"))?;
        let (ptr, len) = (NonNull::from(values).cast::<T>(), values.len());
        Ok(Self {
            ptr,
            len,
            _map: Some(map),
            value: PhantomData,
        })
    }

    /// Borrows the mapped elements for at most the lifetime of the mapping.
    #[inline]
    pub(crate) fn as_slice(&self) -> &[T] {
        // SAFETY: `ptr` and `len` come from a checked cast of the mapping
        // (or are a dangling, empty slice), and the mapping lives as long
        // as `self` and is never written.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

/// One UTF-8 byte stream and its `n + 1` string boundaries.
///
/// Equal consecutive offsets encode an empty string. Both files are mapped
/// together so a later lookup does not depend on the working directory.
pub(crate) struct StrColumn {
    offsets: Mapped<u64>,
    text: Mapped<u8>,
}

impl StrColumn {
    /// Checks the outer boundaries and retains the offset and text mappings.
    ///
    /// With [`super::VERIFY`], also validates the full UTF-8 stream, ordering
    /// and character boundaries. Otherwise those are writer invariants.
    pub(crate) fn open(offsets: &Path, text: &Path) -> io::Result<Self> {
        let invalid = |why: &str| invalid(offsets, why);
        let (offsets, text) = (Mapped::<u64>::open(offsets)?, Mapped::<u8>::open(text)?);
        // Constant time, so always: `len` and the last string need these.
        let ends = offsets.as_slice();
        if ends.first() != Some(&0) || ends.last() != Some(&(text.as_slice().len() as u64)) {
            return Err(invalid("offsets do not cover the text"));
        }
        if super::VERIFY {
            let Ok(whole) = std::str::from_utf8(text.as_slice()) else {
                return Err(invalid("text is not UTF-8"));
            };
            if !ends.is_sorted() || !ends.iter().all(|&o| whole.is_char_boundary(o as usize)) {
                return Err(invalid("offsets are not ordered character boundaries"));
            }
        }
        Ok(Self { offsets, text })
    }

    /// The number of strings.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.offsets.as_slice().len() - 1
    }

    /// Borrows the string between boundaries `i` and `i + 1`.
    ///
    /// # Panics
    ///
    /// Panics if `i` is outside the column. The byte range and its UTF-8
    /// validity rely on the module's file invariants.
    #[inline]
    pub(crate) fn get(&self, i: u32) -> &str {
        let ends = self.offsets.as_slice();
        let (start, end) = (ends[i as usize] as usize, ends[i as usize + 1] as usize);
        // SAFETY: the text is UTF-8 and the offsets are ordered character
        // boundaries within it, so this range is in bounds and its bytes
        // are UTF-8. Guaranteed by the writer for every store (checked by
        // `open` in debug builds, see `VERIFY`); nothing writes the mapping
        // afterwards.
        unsafe { std::str::from_utf8_unchecked(self.text.as_slice().get_unchecked(start..end)) }
    }
}
