//! Sequential writers for fixed-width columns, text, fibres and bitmaps.
//!
//! Call each writer's `finish` method to emit trailing boundaries or partial
//! words and surface buffered I/O failures before publishing the store.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::marker::PhantomData;
use std::path::Path;

use bytemuck::Pod;

/// Writes a column that is in memory.
pub(super) fn write_column<T: Pod>(path: &Path, values: &[T]) -> io::Result<()> {
    std::fs::write(path, bytemuck::cast_slice::<T, u8>(values))
}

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

    /// Writes a column of a few texts that are in memory.
    pub(crate) fn write(dir: &Path, name: &str, texts: &[&str]) -> io::Result<()> {
        let mut out = Self::create(dir, name)?;
        for text in texts {
            out.push(text.as_bytes())?;
        }
        out.finish()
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

/// Where each fibre starts, `f.offsets`, for a function into a set with a
/// known number of elements.
struct Offsets {
    file: ColumnOut<u32>,
    codomain: u32,
    count: u32,
}

impl Offsets {
    fn create(f: &Path, codomain: u32) -> io::Result<Self> {
        let mut file = ColumnOut::create(&f.with_extension("offsets"))?;
        file.push(0)?;
        Ok(Self {
            file,
            codomain,
            count: 0,
        })
    }

    /// One more element in the fibre of `y`. `y` never decreases.
    #[inline]
    fn push(&mut self, y: u32) -> io::Result<()> {
        self.fill(y)?;
        self.count += 1;
        Ok(())
    }

    /// Ends all fibres before that of `y`.
    #[inline]
    fn fill(&mut self, y: u32) -> io::Result<()> {
        while self.file.len() <= u64::from(y) {
            self.file.push(self.count)?;
        }
        Ok(())
    }

    fn finish(mut self) -> io::Result<()> {
        self.fill(self.codomain)?;
        self.file.finish()
    }
}

/// A function on a set that is sorted by it, with its fibres.
pub(crate) struct MonotoneOut {
    values: ColumnOut<u32>,
    offsets: Offsets,
}

impl MonotoneOut {
    pub(crate) fn create(f: &Path, codomain: u32) -> io::Result<Self> {
        Ok(Self {
            values: ColumnOut::create(f)?,
            offsets: Offsets::create(f, codomain)?,
        })
    }

    /// `f(x)` for the next `x`.
    #[inline]
    pub(crate) fn push(&mut self, y: u32) -> io::Result<()> {
        self.offsets.push(y)?;
        self.values.push(y)
    }

    pub(crate) fn finish(self) -> io::Result<()> {
        self.values.finish()?;
        self.offsets.finish()
    }
}

/// The fibres of any other function, `f.offsets` and `f.members`. Its
/// values are written in the order of `X`, but this needs the pairs
/// `(f(x), x)` in ascending order.
pub(crate) struct FibresOut {
    offsets: Offsets,
    members: ColumnOut<u32>,
}

impl FibresOut {
    pub(crate) fn create(f: &Path, codomain: u32) -> io::Result<Self> {
        Ok(Self {
            offsets: Offsets::create(f, codomain)?,
            members: ColumnOut::create(&f.with_extension("members"))?,
        })
    }

    #[inline]
    pub(crate) fn push(&mut self, y: u32, x: u32) -> io::Result<()> {
        self.offsets.push(y)?;
        self.members.push(x)
    }

    pub(crate) fn finish(self) -> io::Result<()> {
        self.offsets.finish()?;
        self.members.finish()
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
