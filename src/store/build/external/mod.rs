//! Sort rows and retain variable-length strings under a shared buffer budget.
//!
//! A [`Sorter`] stores fixed-width rows. Spilling sorts them into temporary
//! runs. [`Sorter::finish`] merges the runs in stages if there are too many
//! to merge at once. [`Heap`] stores the underlying string bytes separately.
//! A [`Str`] carries an offset, length and hash so moving a row never moves
//! its text.
//!
//! The input phase compares [`Buffer::bytes`] across row and text buffers
//! and spills the largest first. [`Spill`] creates a private directory on
//! demand. Later write passes also use it for intermediate ID tables.

mod heap;
mod sorter;

use std::io;
use std::path::{Path, PathBuf};

pub(crate) use heap::{Frozen, Heap, Str};
pub(crate) use sorter::{Row, Run, Sorted, Sorter};

/// A buffer the builder can measure and spill.
pub(crate) trait Buffer {
    /// Bytes held in memory.
    fn bytes(&self) -> usize;
    /// Moves what is held in memory to disk.
    fn spill_now(&mut self, spill: &mut Spill) -> io::Result<()>;
    /// Sets the memory this buffer may use on its own.
    fn set_budget(&mut self, budget: usize);
}

/// Where spill files go: one private directory, made on first use.
pub(crate) struct Spill {
    dir: Option<tempfile::TempDir>,
    next: u64,
}

impl Spill {
    /// Starts a build without creating a temporary directory until the first file.
    pub(crate) fn new() -> Self {
        Self { dir: None, next: 0 }
    }

    /// A fresh file path in the spill directory.
    pub(crate) fn path(&mut self, name: &str) -> io::Result<PathBuf> {
        if self.dir.is_none() {
            self.dir = Some(tempfile::Builder::new().prefix("oceldb-spill-").tempdir()?);
        }
        self.next += 1;
        let dir = self.dir.as_ref().map(tempfile::TempDir::path);
        Ok(dir
            .unwrap_or(Path::new("."))
            .join(format!("{name}.{}", self.next)))
    }

    /// Bytes in spill files right now.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> u64 {
        let Some(dir) = &self.dir else { return 0 };
        let Ok(entries) = std::fs::read_dir(dir.path()) else {
            return 0;
        };
        entries
            .filter_map(|e| e.ok()?.metadata().ok())
            .map(|m| m.len())
            .sum()
    }
}

/// The most bytes per in-memory block of rows or strings. Buffers grow by
/// whole blocks and never reallocate: growing one large vector would
/// briefly hold the old and the new copy, three times what it stores.
pub(crate) const BLOCK: usize = 4 << 20;

/// Bytes per block for a budget: small enough that a block is a small
/// part of the budget, so starting one never pushes the builder far over
/// its limit.
pub(crate) fn block_bytes(budget: usize) -> usize {
    (budget / 32).clamp(1, BLOCK)
}
