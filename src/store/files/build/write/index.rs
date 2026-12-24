//! The hash table that finds a name, see [`Names`](crate::store::names::Names).

use std::fs::File;
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::store::names::{EMPTY, capacity, hash_of, home};

/// Writes `n` entries supplied in ascending hash order.
///
/// Linear probing places each name at the first free slot at or after
/// its home position, wrapping at the end. Sorted input lets the writer
/// fill the file sequentially and patch wrapped entries at the front.
pub(super) fn write_index(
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
pub(super) fn write_small_index(path: &Path, names: &[&str]) -> io::Result<()> {
    let mut entries: Vec<(u64, u32)> = names
        .iter()
        .enumerate()
        .map(|(i, n)| (hash_of(n), i as u32))
        .collect();
    entries.sort_unstable();
    write_index(path, names.len(), entries.into_iter().map(Ok))
}
