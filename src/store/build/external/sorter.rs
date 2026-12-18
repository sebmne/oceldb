//! External sorting for fixed-width [`Row`] values.
//!
//! The in-memory path sorts once. When a buffer fills, the sorter writes a
//! sorted run and reuses the budget for later rows. Finalization merges only
//! as many runs at a time as the budget allows, with a minimum fan-in of two.
//!
//! The two paths must agree on tie order. Put the input sequence in the key
//! wherever order is observable. A run number alone depends on the budget.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};

use bytemuck::Pod;

use super::{Buffer, Spill, block_bytes};

/// Bytes read from a run at a time while merging.
const CHUNK: usize = 64 * 1024;

/// A plain-data row with an ordering shared by in-memory sorting and run merging.
pub(crate) trait Row: Pod {
    /// The complete comparison key, including any tie-breaker.
    type Key: Ord;
    /// Computes the key without following references into the string heap.
    fn key(&self) -> Self::Key;
}

/// Collects rows and yields them sorted by their key.
pub(crate) struct Sorter<T> {
    /// Rows in memory, in blocks of `per_block`.
    blocks: Vec<Vec<T>>,
    per_block: usize,
    /// Rows in memory beyond which they go to a run by themselves.
    capacity: usize,
    budget: usize,
    runs: Vec<PathBuf>,
    /// Rows pushed so far: the input position of the next row.
    pushed: u64,
    name: &'static str,
}

impl<T: Row> Sorter<T> {
    /// Keeps at most about `budget` bytes of rows in memory.
    pub(crate) fn new(name: &'static str, budget: usize) -> Self {
        let mut sorter = Self {
            blocks: Vec::new(),
            per_block: 1,
            capacity: 0,
            budget: 0,
            runs: Vec::new(),
            pushed: 0,
            name,
        };
        sorter.set_budget(budget);
        sorter
    }

    /// The input position the next pushed row gets: rows carry it as
    /// their last sort key, so ties keep input order.
    pub(crate) fn next_seq(&self) -> u64 {
        self.pushed
    }

    /// Rows pushed so far.
    pub(crate) fn pushed(&self) -> u64 {
        self.pushed
    }

    /// Counts rows still buffered, excluding rows in completed runs.
    fn len(&self) -> usize {
        self.blocks.iter().map(Vec::len).sum()
    }

    /// Appends a row, spilling the current blocks when a new one would exceed capacity.
    ///
    /// The caller obtains [`Self::next_seq`] before constructing the row.
    /// The sequence continues across spills.
    #[inline]
    pub(crate) fn push(&mut self, row: T, spill: &mut Spill) -> io::Result<()> {
        self.pushed += 1;
        match self.blocks.last_mut() {
            Some(block) if block.len() < block.capacity() => block.push(row),
            _ => {
                if self.len() >= self.capacity {
                    self.spill(spill)?;
                }
                let mut block = Vec::with_capacity(self.per_block);
                block.push(row);
                self.blocks.push(block);
            }
        }
        Ok(())
    }

    /// Sorts the blocks in memory and merges them into one run file.
    fn spill(&mut self, spill: &mut Spill) -> io::Result<()> {
        let path = spill.path(self.name)?;
        let mut file = BufWriter::with_capacity(1 << 16, File::create(&path)?);
        let rows = self.sorted_rows();
        file.write_all(bytemuck::cast_slice(&rows))?;
        file.flush()?;
        self.runs.push(path);
        Ok(())
    }

    /// Consolidates the resident blocks into a vector and sorts it in place.
    ///
    /// Blocks are released as they are copied. The input budget reserves
    /// space for the new vector during this step.
    fn sorted_rows(&mut self) -> Vec<T> {
        let mut rows = Vec::with_capacity(self.len());
        for block in std::mem::take(&mut self.blocks) {
            rows.extend_from_slice(&block);
        }
        rows.sort_unstable_by_key(T::key);
        rows
    }

    /// How many runs can be read at once within the budget.
    fn fan_in(&self) -> usize {
        (self.budget / CHUNK).max(2)
    }

    /// Returns a single ordered stream, merging older runs first when necessary.
    ///
    /// A stream backed by files owns the remaining run paths. Reading it can
    /// still fail after this method has returned successfully.
    pub(crate) fn finish(mut self, spill: &mut Spill) -> io::Result<Sorted<T>> {
        if self.runs.is_empty() {
            return Ok(Sorted::Memory(self.sorted_rows().into_iter()));
        }
        self.spill_now(spill)?;
        // Merge the oldest runs until the rest can be read at once.
        let fan_in = self.fan_in();
        while self.runs.len() > fan_in {
            let group: Vec<PathBuf> = self.runs.drain(..fan_in).collect();
            let mut merge = Merge::<T>::open(&group, self.budget)?;
            let path = spill.path(self.name)?;
            let mut out = BufWriter::new(File::create(&path)?);
            while let Some(row) = merge.next_row()? {
                out.write_all(bytemuck::bytes_of(&row))?;
            }
            out.flush()?;
            drop(merge);
            for p in group {
                fs::remove_file(p)?;
            }
            self.runs.push(path);
        }
        Ok(Sorted::Merge(
            Merge::open(&self.runs, self.budget)?,
            std::mem::take(&mut self.runs),
        ))
    }
}

impl<T: Row> Buffer for Sorter<T> {
    fn bytes(&self) -> usize {
        self.blocks.iter().map(Vec::capacity).sum::<usize>() * size_of::<T>()
    }

    /// Writes the rows held in memory as a run.
    fn spill_now(&mut self, spill: &mut Spill) -> io::Result<()> {
        if self.blocks.is_empty() {
            Ok(())
        } else {
            self.spill(spill)
        }
    }

    /// Adjusts future block sizes and merge fan-in without rewriting existing runs.
    fn set_budget(&mut self, budget: usize) {
        self.budget = budget;
        self.capacity = (budget / size_of::<T>()).max(1);
        self.per_block = (block_bytes(budget) / size_of::<T>()).max(1);
    }
}

/// Sorted rows from a [`Sorter`].
pub(crate) enum Sorted<T: Row> {
    Memory(std::vec::IntoIter<T>),
    /// The merge and the run files it reads, removed when done.
    Merge(Merge<T>, Vec<PathBuf>),
}

impl<T: Row> Sorted<T> {
    /// The next row, or an I/O error reading a run.
    #[inline]
    pub(crate) fn next_row(&mut self) -> io::Result<Option<T>> {
        match self {
            Self::Memory(rows) => Ok(rows.next()),
            Self::Merge(merge, _) => merge.next_row(),
        }
    }
}

impl<T: Row> Drop for Sorted<T> {
    fn drop(&mut self) {
        if let Self::Merge(_, runs) = self {
            for p in runs {
                let _ = fs::remove_file(p);
            }
        }
    }
}

/// A k-way merge of sorted run files.
pub(crate) struct Merge<T: Row> {
    runs: Vec<Run<T>>,
    heads: BinaryHeap<Reverse<Head<T, T::Key>>>,
}

impl<T: Row> Merge<T> {
    /// Divides the read budget across the runs and queues one head per nonempty run.
    fn open(paths: &[PathBuf], budget: usize) -> io::Result<Self> {
        let bytes = (budget / paths.len().max(1)).clamp(size_of::<T>(), 1 << 20);
        let rows = (bytes / size_of::<T>()).max(1);
        let mut runs = Vec::with_capacity(paths.len());
        let mut heads = BinaryHeap::with_capacity(paths.len());
        for (i, path) in paths.iter().enumerate() {
            let mut run = Run::<T>::open(path, rows)?;
            if let Some(row) = run.next()? {
                heads.push(Reverse(Head {
                    key: row.key(),
                    run: i,
                    row,
                }));
            }
            runs.push(run);
        }
        Ok(Self { runs, heads })
    }

    /// Emits the smallest queued row and advances just the run it came from.
    fn next_row(&mut self) -> io::Result<Option<T>> {
        let Some(Reverse(head)) = self.heads.pop() else {
            return Ok(None);
        };
        if let Some(row) = self.runs[head.run].next()? {
            self.heads.push(Reverse(Head {
                key: row.key(),
                run: head.run,
                row,
            }));
        }
        Ok(Some(head.row))
    }
}

/// The smallest unread row of one run.
pub(crate) struct Head<T, K> {
    key: K,
    run: usize,
    row: T,
}

impl<T, K: Ord> PartialEq for Head<T, K> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.run == other.run
    }
}
impl<T, K: Ord> Eq for Head<T, K> {}
impl<T, K: Ord> PartialOrd for Head<T, K> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<T, K: Ord> Ord for Head<T, K> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (&self.key, self.run).cmp(&(&other.key, other.run))
    }
}

/// Reads one run file in chunks, into one buffer.
pub(crate) struct Run<T> {
    file: File,
    chunk: Vec<T>,
    next: usize,
}

impl<T: Pod> Run<T> {
    /// Opens a run with room for `rows` complete records in each read buffer.
    pub(crate) fn open(path: &Path, rows: usize) -> io::Result<Self> {
        Ok(Self {
            file: File::open(path)?,
            chunk: Vec::with_capacity(rows),
            next: 0,
        })
    }

    /// Reads the next complete row, returning `None` only on a row boundary.
    #[inline]
    pub(crate) fn next(&mut self) -> io::Result<Option<T>> {
        if self.next == self.chunk.len() {
            self.refill()?;
            if self.chunk.is_empty() {
                return Ok(None);
            }
        }
        self.next += 1;
        Ok(Some(self.chunk[self.next - 1]))
    }

    /// Combines short reads and rejects a final partial row as invalid data.
    fn refill(&mut self) -> io::Result<()> {
        let rows = self.chunk.capacity();
        self.chunk.resize(rows, T::zeroed());
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut self.chunk);
        let mut filled = 0;
        while filled < bytes.len() {
            match self.file.read(&mut bytes[filled..])? {
                0 => break,
                n => filled += n,
            }
        }
        if filled % size_of::<T>() != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated run"));
        }
        self.chunk.truncate(filled / size_of::<T>());
        self.next = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
    #[repr(C)]
    struct Row {
        key: u64,
        seq: u64,
    }

    impl super::Row for Row {
        type Key = (u64, u64);
        fn key(&self) -> (u64, u64) {
            (self.key, self.seq)
        }
    }

    fn drain(mut s: Sorted<Row>) -> Vec<Row> {
        let mut out = vec![];
        while let Some(r) = s.next_row().unwrap() {
            out.push(r);
        }
        out
    }

    fn rows(n: u64) -> Vec<Row> {
        (0..n)
            .map(|i| Row {
                key: (i * 7919) % 1000,
                seq: i,
            })
            .collect()
    }

    #[test]
    fn sorts_alike_in_memory_with_one_merge_and_with_several_passes() {
        let mut expect = rows(50_000);
        expect.sort_by_key(|r| (r.key, r.seq));
        // In memory; 4 runs, one merge; 800 runs of 1 KB with fan-in 2.
        for budget in [1 << 30, 200_000, 1024] {
            let mut spill = Spill::new();
            let mut s = Sorter::new("t", budget);
            for r in rows(50_000) {
                s.push(r, &mut spill).unwrap();
            }
            let sorted = s.finish(&mut spill).unwrap();
            assert_eq!(drain(sorted), expect, "budget {budget}");
            assert_eq!(spill.bytes(), 0, "run files are removed after the merge");
        }
    }

    #[test]
    fn an_empty_sorter_yields_nothing() {
        let mut spill = Spill::new();
        let s = Sorter::<Row>::new("e", 1);
        assert!(drain(s.finish(&mut spill).unwrap()).is_empty());
    }
}
