//! Membership of distinct records in a projection or a relative path.

use rapidhash::{HashSetExt, RapidHashSet};

use super::Record;
use crate::store::Snapshot;

// Seven keys, a length and the enum tag fit in 32 bytes on 64-bit targets.
const INLINE: usize = 7;

// Switch well before a hash table would fill the bitmap's memory budget.
// A bitmap costs 128 bytes per reached key at this density. Switching
// early avoids repeated hashing and resizing on the way to a dense scan.
const POSITIONS_PER_KEY: usize = 1024;
const MAX_INITIAL_CAPACITY: usize = 512;

/// Each projection grows independently. Only the membership test changes
/// representation. The cursor always emits records in encounter order.
pub(super) enum Seen {
    Inline { keys: [u32; INLINE], len: u8 },
    // Box the table header so every other projection stays small.
    Sparse(Box<RapidHashSet<u32>>),
    Dense(Vec<u64>),
}

impl Default for Seen {
    fn default() -> Self {
        Self::Inline {
            keys: [0; INLINE],
            len: 0,
        }
    }
}

impl Seen {
    #[inline]
    pub(super) fn insert(&mut self, store: &Snapshot, record: Record) -> bool {
        let (position, count) = match record {
            Record::Event(e) => (e.pos(), store.events().len()),
            Record::Object(o) => (o.pos(), store.objects().len()),
            Record::Link(l, ..) => (l.pos(), store.link_count()),
            Record::Relation(r, ..) => (r.pos(), store.relation_count()),
        };
        match self {
            Self::Dense(bits) => mark(bits, position),
            _ => self.insert_sparse(position, count),
        }
    }

    // Keep hash table growth out of the cursor's dense traversal loop.
    #[inline(never)]
    fn insert_sparse(&mut self, position: u32, count: usize) -> bool {
        let threshold = count.div_ceil(POSITIONS_PER_KEY);
        match self {
            Self::Inline { keys, len } => {
                let used = *len as usize;
                if keys[..used].contains(&position) {
                    return false;
                }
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
            Self::Dense(_) => unreachable!("dense projections insert directly"),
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
