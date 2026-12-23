//! Adaptive membership for positions in a single record sort.

use rapidhash::{HashSetExt, RapidHashSet};

// Seven keys, a length and the enum tag fit in 32 bytes on 64-bit targets.
const INLINE: usize = 7;

// Switch well before a hash table would fill the bitmap's memory budget.
// A bitmap costs 128 bytes per reached key at this density. Switching
// early avoids repeated hashing and resizing on the way to a dense scan.
const POSITIONS_PER_KEY: usize = 1024;
const MAX_INITIAL_CAPACITY: usize = 512;

/// The caller supplies the same domain size on every insertion. Keeping
/// it outside the set saves space in cursors with many projection slots.
pub(super) enum KeySet {
    Inline { keys: [u32; INLINE], len: u8 },
    // Box the table header so every other projection stays small.
    Sparse(Box<RapidHashSet<u32>>),
    Dense(Vec<u64>),
}

impl Default for KeySet {
    fn default() -> Self {
        Self::Inline {
            keys: [0; INLINE],
            len: 0,
        }
    }
}

impl KeySet {
    /// Only an inline set can be empty. Promotion requires several
    /// insertions and keys are never removed.
    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Inline { len: 0, .. })
    }

    /// Returns whether this position has already been inserted.
    #[inline]
    pub(super) fn contains(&self, position: u32) -> bool {
        match self {
            Self::Inline { keys, len } => keys[..*len as usize].contains(&position),
            Self::Sparse(keys) => keys.contains(&position),
            Self::Dense(bits) => bits[position as usize / 64] & (1u64 << (position % 64)) != 0,
        }
    }

    /// Consume a membership test chosen as a scan source. Bitmap words
    /// already follow scan order, so only sparse keys need sorting.
    pub(super) fn into_sorted(self) -> Vec<u32> {
        let mut positions = match self {
            Self::Inline { keys, len } => keys[..len as usize].to_vec(),
            Self::Sparse(keys) => keys.into_iter().collect(),
            Self::Dense(bits) => {
                let mut positions = Vec::new();
                for (i, mut word) in bits.into_iter().enumerate() {
                    while word != 0 {
                        positions.push(i as u32 * 64 + word.trailing_zeros());
                        word &= word - 1;
                    }
                }
                return positions;
            }
        };
        positions.sort_unstable();
        positions
    }

    /// Returns true on the first insertion of a position.
    #[inline]
    pub(super) fn insert(&mut self, position: u32, count: usize) -> bool {
        debug_assert!((position as usize) < count);
        match self {
            Self::Dense(bits) => mark(bits, position),
            _ => self.insert_sparse(position, count),
        }
    }

    // Keep hash table growth out of the dense insertion loop.
    #[inline(never)]
    fn insert_sparse(&mut self, position: u32, count: usize) -> bool {
        let threshold = count.div_ceil(POSITIONS_PER_KEY);
        match self {
            Self::Inline { .. } if self.contains(position) => return false,
            Self::Inline { keys, len } => {
                let used = *len as usize;
                if used < INLINE {
                    keys[used] = position;
                    *len += 1;
                    return true;
                }
                let all = keys.iter().copied().chain([position]);
                *self = if threshold <= INLINE + 1 {
                    Self::bitmap(count, all)
                } else {
                    let mut set = RapidHashSet::with_capacity(threshold.min(MAX_INITIAL_CAPACITY));
                    set.extend(all);
                    Self::Sparse(Box::new(set))
                };
            }
            Self::Sparse(keys) => {
                if !keys.insert(position) {
                    return false;
                }
                if keys.len() >= threshold {
                    *self = Self::bitmap(count, keys.iter().copied());
                }
            }
            Self::Dense(_) => unreachable!("dense sets insert directly"),
        }
        true
    }

    fn bitmap(count: usize, keys: impl Iterator<Item = u32>) -> Self {
        let mut bits = vec![0; count.div_ceil(64)];
        for key in keys {
            mark(&mut bits, key);
        }
        Self::Dense(bits)
    }
}

#[inline]
fn mark(bits: &mut [u64], position: u32) -> bool {
    let word = &mut bits[position as usize / 64];
    let mask = 1 << (position % 64);
    let fresh = *word & mask == 0;
    *word |= mask;
    fresh
}
