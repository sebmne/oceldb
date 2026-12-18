//! Store text separately so sort runs can refer to it by stable byte offsets.
//!
//! The logical address space consists of the spilled prefix followed by
//! resident blocks. No string straddles a block boundary. Freezing either
//! indexes those blocks or finishes and maps the spill file.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use bytemuck::{Pod, Zeroable};

use super::{Buffer, Spill, block_bytes};
use crate::store::disk::Mapped;
use crate::store::index::hash_of;

/// A string in a [`Heap`]: its hash and where its bytes are.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Str {
    pub(crate) hash: u64,
    pub(crate) offset: u64,
    pub(crate) len: u64,
}

/// Append-only bytes for strings: in memory in blocks, moved to a file
/// when the builder needs the memory. Read back after [`Heap::freeze`].
pub(crate) struct Heap {
    /// Blocks in memory and the offset of the first one's first byte.
    blocks: Vec<Vec<u8>>,
    start: u64,
    /// Bytes in the blocks, so the next offset is known without a sum.
    held: u64,
    /// The largest block to start.
    block: usize,
    file: Option<(PathBuf, BufWriter<File>)>,
}

impl Heap {
    /// A heap whose blocks are a small part of `budget`.
    pub(crate) fn new(budget: usize) -> Self {
        Self {
            blocks: Vec::new(),
            start: 0,
            held: 0,
            block: block_bytes(budget),
            file: None,
        }
    }

    /// Stores `s` and returns where it is. Offsets run on across blocks
    /// and the file, which holds the blocks back to back.
    pub(crate) fn push(&mut self, s: &str) -> Str {
        let offset = self.start + self.held;
        let fits = self
            .blocks
            .last()
            .is_some_and(|b| b.capacity() - b.len() >= s.len());
        if !fits {
            // Blocks grow up to the largest size, so small logs stay small.
            let last = self.blocks.last().map_or(0, Vec::capacity);
            let size = (2 * last)
                .clamp(4 << 10, self.block.max(4 << 10))
                .max(s.len());
            self.blocks.push(Vec::with_capacity(size));
        }
        if let Some(block) = self.blocks.last_mut() {
            block.extend_from_slice(s.as_bytes());
        }
        self.held += s.len() as u64;
        Str {
            hash: hash_of(s),
            offset,
            len: s.len() as u64,
        }
    }

    /// Ends writing. The bytes stay readable as long as the result lives.
    pub(crate) fn freeze(mut self, spill: &mut Spill) -> io::Result<Frozen> {
        if self.file.is_none() {
            let mut starts = Vec::with_capacity(self.blocks.len());
            let mut at = 0u64;
            for b in &self.blocks {
                starts.push(at);
                at += b.len() as u64;
            }
            return Ok(Frozen::Memory(self.blocks, starts));
        }
        self.spill_now(spill)?;
        let Some((path, mut file)) = self.file.take() else {
            return Ok(Frozen::Memory(Vec::new(), Vec::new()));
        };
        file.flush()?;
        drop(file);
        Ok(Frozen::Mapped(Mapped::open(&path)?))
    }
}

impl Buffer for Heap {
    fn bytes(&self) -> usize {
        self.blocks.iter().map(Vec::capacity).sum()
    }

    /// Moves the blocks held in memory to the file.
    fn spill_now(&mut self, spill: &mut Spill) -> io::Result<()> {
        if self.blocks.is_empty() {
            return Ok(());
        }
        if self.file.is_none() {
            let path = spill.path("heap")?;
            let file = BufWriter::new(File::create(&path)?);
            self.file = Some((path, file));
        }
        if let Some((_, file)) = &mut self.file {
            for block in &self.blocks {
                file.write_all(block)?;
                self.start += block.len() as u64;
            }
        }
        self.blocks = Vec::new();
        self.held = 0;
        Ok(())
    }

    /// Keeps new blocks a small part of `budget`.
    fn set_budget(&mut self, budget: usize) {
        self.block = block_bytes(budget);
    }
}

/// The bytes of a finished [`Heap`].
pub(crate) enum Frozen {
    /// Blocks and the offset each starts at.
    Memory(Vec<Vec<u8>>, Vec<u64>),
    Mapped(Mapped<u8>),
}

impl Frozen {
    /// Borrows the bytes for a string allocated by this heap.
    ///
    /// In memory, the last block starting at or before the offset contains
    /// the entire string. In a mapped heap the same offset indexes the file
    /// directly. Keys from a different heap have no meaning here.
    #[inline]
    pub(crate) fn bytes(&self, s: Str) -> &[u8] {
        match self {
            Self::Memory(blocks, starts) => {
                // A string never spans blocks.
                let b = starts.partition_point(|&x| x <= s.offset) - 1;
                let at = (s.offset - starts[b]) as usize;
                &blocks[b][at..at + s.len as usize]
            }
            Self::Mapped(m) => &m.as_slice()[s.offset as usize..(s.offset + s.len) as usize],
        }
    }

    /// The string `s` points to, for error messages.
    pub(crate) fn get(&self, s: Str) -> String {
        // The heap holds only whole `&str`s, pushed by `Heap::push`.
        String::from_utf8_lossy(self.bytes(s)).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::build::external::BLOCK;

    #[test]
    fn the_heap_returns_its_strings_in_memory_and_on_disk() {
        for spill_every in [usize::MAX, 7] {
            let mut spill = Spill::new();
            let mut heap = Heap::new(1 << 20);
            let mut words: Vec<String> = (0..1000).map(|i| format!("wört{i}")).collect();
            words.push("x".repeat(BLOCK + 1)); // larger than a block
            let mut refs = vec![];
            for (i, w) in words.iter().enumerate() {
                refs.push(heap.push(w));
                if i % spill_every == spill_every - 1 {
                    heap.spill_now(&mut spill).unwrap();
                }
            }
            let frozen = heap.freeze(&mut spill).unwrap();
            for (w, r) in words.iter().zip(&refs) {
                assert_eq!(frozen.get(*r), *w);
                assert_eq!(r.hash, hash_of(w));
            }
        }
    }
}
