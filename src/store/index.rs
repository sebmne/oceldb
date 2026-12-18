//! Name lookup: an injective name function (event ID, activity name, ...)
//! read backwards, as an open-addressing hash table stored in one file.

use std::fs::File;
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use rapidhash::v3::rapidhash_v3 as hash;

use super::column::{Column, Strings, invalid};

/// Unused probe slot. Record positions must never reach this sentinel.
const EMPTY: u32 = u32::MAX;

/// An open-addressed index from unique text to stored position.
///
/// The on-disk contract includes the hash algorithm, capacity rule, home
/// slot and probing order. A reader must agree with the writer on all four
/// to avoid reporting a present name as absent.
pub(crate) struct NameIndex {
    slots: Column<u32>,
}

/// The table size for `n` names: at least twice as many slots.
pub(crate) fn capacity(n: usize) -> usize {
    (n * 2).next_power_of_two().max(2)
}

/// The slot a probe for `hash` starts at: its top bits. Names sorted by
/// hash are sorted by home slot, so a table can be written front to back
/// from a sorted stream (see [`NameIndex::write_sorted`]).
#[inline]
fn home(hash: u64, capacity: usize) -> usize {
    (hash >> (64 - capacity.trailing_zeros())) as usize
}

/// The hash a name is looked up by.
#[inline]
pub(crate) fn hash_of(name: &str) -> u64 {
    hash(name.as_bytes())
}

impl NameIndex {
    /// Writes `n` entries supplied in ascending hash order.
    ///
    /// Linear probing places each name at the first free slot at or after
    /// its home position, wrapping at the end. Sorted input lets the writer
    /// fill the file sequentially and patch wrapped entries at the front.
    pub(crate) fn write_sorted(
        path: &Path,
        n: usize,
        entries: impl Iterator<Item = io::Result<(u64, u32)>>,
    ) -> io::Result<()> {
        let capacity = capacity(n);
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        let mut out = BufWriter::new(file);
        let mut next = 0usize;
        let mut wrapped = Vec::new();
        for entry in entries {
            let (hash, pos) = entry?;
            let slot = home(hash, capacity).max(next);
            if slot >= capacity {
                wrapped.push(pos);
                continue;
            }
            for _ in next..slot {
                out.write_all(&EMPTY.to_le_bytes())?;
            }
            out.write_all(&pos.to_le_bytes())?;
            next = slot + 1;
        }
        for _ in next..capacity {
            out.write_all(&EMPTY.to_le_bytes())?;
        }
        let mut file = out.into_inner().map_err(|e| e.into_error())?;
        // Every slot from a wrapped name's home to the end is taken, so it
        // continues at slot 0: give it the first free slot from there.
        let mut slot = 0u64;
        let mut word = [0u8; 4];
        for pos in wrapped {
            loop {
                file.seek(SeekFrom::Start(4 * slot))?;
                file.read_exact(&mut word)?;
                slot += 1;
                if u32::from_le_bytes(word) == EMPTY {
                    break;
                }
            }
            file.seek(SeekFrom::Start(4 * (slot - 1)))?;
            file.write_all(&pos.to_le_bytes())?;
        }
        file.flush()
    }

    /// Writes the table for a few distinct names held in memory.
    pub(crate) fn write(path: &Path, names: &[&str]) -> io::Result<()> {
        let mut entries: Vec<(u64, u32)> = names
            .iter()
            .enumerate()
            .map(|(i, n)| (hash_of(n), i as u32))
            .collect();
        entries.sort_unstable();
        Self::write_sorted(path, names.len(), entries.into_iter().map(Ok))
    }

    /// Maps the probe table and checks that its length is a power of two.
    ///
    /// [`Self::check`] additionally checks reachability against the name column.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let slots = Column::open(path)?;
        if !slots.len().is_power_of_two() {
            return Err(invalid(path, "table size is not a power of two"));
        }
        Ok(Self { slots })
    }

    /// Checks the table against the names it indexes: a power-of-two size
    /// with at least one free slot, each position exactly once, and each
    /// name found at its own position.
    pub(crate) fn check(&self, names: &Strings, path: &Path) -> io::Result<()> {
        let slots = self.slots.as_slice();
        let n = names.len();
        if slots.len() <= n {
            return Err(invalid(path, "table has no free slot"));
        }
        let mut seen = vec![false; n];
        for &pos in slots {
            if pos == EMPTY {
                continue;
            }
            match seen.get_mut(pos as usize) {
                Some(seen @ false) => *seen = true,
                _ => return Err(invalid(path, "position out of range or twice in the table")),
            }
        }
        if seen.iter().any(|&s| !s) {
            return Err(invalid(path, "a position is missing from the table"));
        }
        for i in 0..n as u32 {
            if self.find(names, names.get(i)) != Some(i) {
                return Err(invalid(path, "a name is not found at its position"));
            }
        }
        Ok(())
    }

    /// The position whose name in `names` is `name`.
    #[inline]
    pub(crate) fn find(&self, names: &Strings, name: &str) -> Option<u32> {
        let slots = self.slots.as_slice();
        let mask = slots.len() - 1;
        let mut slot = home(hash_of(name), slots.len());
        // At most one round: a checked table always has a free slot, and
        // the bound keeps a lookup finite even if it had none.
        for _ in 0..slots.len() {
            let pos = slots[slot];
            if pos == EMPTY {
                return None;
            }
            if names.get(pos) == name {
                return Some(pos);
            }
            slot = (slot + 1) & mask;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Many names in a tiny table section force runs past the end.
    #[test]
    fn every_name_is_found_including_those_that_wrap() {
        let dir = tempfile::tempdir().unwrap();
        for n in [0usize, 1, 2, 3, 100, 5000] {
            let names: Vec<String> = (0..n).map(|i| format!("n{i}")).collect();
            let refs: Vec<&str> = names.iter().map(String::as_str).collect();
            let path = dir.path().join(format!("i{n}"));
            NameIndex::write(&path, &refs).unwrap();
            let sdir = dir.path().join(format!("s{n}"));
            std::fs::create_dir(&sdir).unwrap();
            Strings::write(&sdir, "name", refs.iter().copied()).unwrap();
            let strings = Strings::open(&sdir, "name").unwrap();
            let index = NameIndex::open(&path).unwrap();
            index.check(&strings, &path).unwrap();
            for (i, name) in refs.iter().enumerate() {
                assert_eq!(index.find(&strings, name), Some(i as u32));
            }
            assert_eq!(index.find(&strings, "absent"), None);
        }
        // All names with the top home slot: every one but the first wraps.
        let path = dir.path().join("wrap");
        let entries = (0..5u32).map(|p| Ok((u64::MAX, p)));
        NameIndex::write_sorted(&path, 5, entries).unwrap();
        let slots: Vec<u32> = std::fs::read(&path)
            .unwrap()
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
            .collect();
        assert_eq!(&slots[..4], &[1, 2, 3, 4]);
        assert_eq!(slots[15], 0);
    }
}
