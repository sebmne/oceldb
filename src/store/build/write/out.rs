//! Sequential writers for fixed-width columns, text, fibres and bitmaps.
//!
//! Call each writer's `finish` method to emit trailing boundaries or partial
//! words and surface buffered I/O failures before publishing the store.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};

use bytemuck::Pod;

/// A column file written in order.
pub(crate) struct ColumnOut<T> {
    file: BufWriter<File>,
    len: u64,
    value: PhantomData<T>,
}

impl<T: Pod> ColumnOut<T> {
    /// Creates or truncates a column and starts its element count at zero.
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        Ok(Self {
            file: BufWriter::with_capacity(1 << 16, File::create(path)?),
            len: 0,
            value: PhantomData,
        })
    }

    /// Appends the native representation of one plain-data element.
    #[inline]
    pub(crate) fn push(&mut self, value: T) -> io::Result<()> {
        self.len += 1;
        self.file.write_all(bytemuck::bytes_of(&value))
    }

    /// Returns the number of elements appended, including buffered writes.
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// Flushes the buffered column and reports delayed write errors.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// A string column (`name.offsets`, `name.bytes`) written in order.
pub(crate) struct StrOut {
    offsets: ColumnOut<u64>,
    bytes: BufWriter<File>,
    end: u64,
}

impl StrOut {
    /// Opens the byte stream and writes the leading zero offset, even for an empty column.
    pub(crate) fn create(dir: &Path, name: &str) -> io::Result<Self> {
        let mut offsets = ColumnOut::create(&dir.join(format!("{name}.offsets")))?;
        offsets.push(0)?;
        let bytes = File::create(dir.join(format!("{name}.bytes")))?;
        Ok(Self {
            offsets,
            bytes: BufWriter::with_capacity(1 << 16, bytes),
            end: 0,
        })
    }

    #[inline]
    /// Appends a string, given as bytes the caller knows are UTF-8.
    pub(crate) fn push(&mut self, s: &[u8]) -> io::Result<()> {
        self.bytes.write_all(s)?;
        self.end += s.len() as u64;
        self.offsets.push(self.end)
    }

    /// Flushes string bytes and offsets, including the final byte boundary.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        self.bytes.flush()?;
        self.offsets.finish()
    }
}

/// The fibres of f: X → Y, from the pairs (f(x), x) in order of (f(x), x).
/// Writes `name.offsets`, and `name.members` unless X is sorted by f
/// (then the members are 0, 1, 2, ... and not stored).
pub(crate) struct FibresOut {
    offsets: ColumnOut<u32>,
    members: ColumnOut<u32>,
    members_path: PathBuf,
    codomain: u32,
    /// Offsets written so far, minus the leading 0.
    next: u32,
    count: u32,
    identity: bool,
}

impl FibresOut {
    /// Starts a fibre index with one range for each of the `codomain` keys.
    pub(crate) fn create(dir: &Path, name: &str, codomain: u32) -> io::Result<Self> {
        let mut offsets = ColumnOut::create(&dir.join(format!("{name}.offsets")))?;
        offsets.push(0)?;
        let members_path = dir.join(format!("{name}.members"));
        Ok(Self {
            offsets,
            members: ColumnOut::create(&members_path)?,
            members_path,
            codomain,
            next: 0,
            count: 0,
            identity: true,
        })
    }

    /// The next pair. `y` never decreases.
    #[inline]
    pub(crate) fn push(&mut self, y: u32, x: u32) -> io::Result<()> {
        while self.next < y {
            self.offsets.push(self.count)?;
            self.next += 1;
        }
        self.identity &= x == self.count;
        self.count += 1;
        self.members.push(x)
    }

    /// Completes trailing empty ranges and omits the identity member permutation.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        while self.next < self.codomain {
            self.offsets.push(self.count)?;
            self.next += 1;
        }
        self.offsets.finish()?;
        self.members.finish()?;
        if self.identity {
            fs::remove_file(&self.members_path)?;
        }
        Ok(())
    }
}

/// A presence bitmap written in order of slots.
pub(crate) struct BitsOut {
    out: ColumnOut<u64>,
    word: u64,
    /// Slots written so far.
    slots: u64,
}

impl BitsOut {
    /// Initializes the first bitmap word with every slot absent.
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        Ok(Self {
            out: ColumnOut::create(path)?,
            word: 0,
            slots: 0,
        })
    }

    /// Packs slots from the least significant bit and emits each full word.
    #[inline]
    pub(crate) fn push(&mut self, set: bool) -> io::Result<()> {
        self.word |= u64::from(set) << (self.slots % 64);
        self.slots += 1;
        if self.slots.is_multiple_of(64) {
            self.out.push(self.word)?;
            self.word = 0;
        }
        Ok(())
    }

    /// Pads the last partial word with zero bits before flushing.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        if !self.slots.is_multiple_of(64) {
            self.out.push(self.word)?;
        }
        self.out.finish()
    }
}
