//! Names of rows, which can also be looked up.

use std::marker::PhantomData;

use rapidhash::v3::rapidhash_v3 as hash;

use super::mapped::{Mapped, Strings};
use super::row::{Row, Rows};

/// A different text for each row of a table.
///
/// The slots are a hash table with open addressing. The search for a name
/// begins at its [`home`] and ends at the first [`EMPTY`] slot.
pub(crate) struct Names<R> {
    pub(super) texts: Strings,
    pub(super) slots: Mapped<u32>,
    row: PhantomData<fn(R)>,
}

/// A slot without a row.
pub(super) const EMPTY: u32 = u32::MAX;

/// The number of slots for `n` names: at least twice as many.
pub(super) fn capacity(n: usize) -> usize {
    (n * 2).next_power_of_two().max(2)
}

/// Where the search for a name begins: at the top bits of its hash. So names
/// in the order of their hashes are also in the order of their slots.
#[inline]
pub(super) fn home(hash: u64, capacity: usize) -> usize {
    (hash >> (64 - capacity.trailing_zeros())) as usize
}

#[inline]
pub(super) fn hash_of(name: &str) -> u64 {
    hash(name.as_bytes())
}

impl<R: Row> Names<R> {
    pub(super) fn new(texts: Strings, slots: Mapped<u32>) -> Self {
        let row = PhantomData;
        Self { texts, slots, row }
    }

    /// The number of rows of the table.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.texts.len()
    }

    /// All rows of the table.
    #[inline]
    pub(crate) fn rows(&self) -> Rows<'static, R> {
        Rows::from(R::at(0)..R::at(self.len() as u32))
    }

    #[inline]
    pub(crate) fn get(&self, row: R) -> &str {
        self.texts.get(row.pos())
    }

    #[inline]
    pub(crate) fn find(&self, name: &str) -> Option<R> {
        let slots = &self.slots;
        let mask = slots.len() - 1;
        let mut slot = home(hash_of(name), slots.len());
        // At most one round: there is always a free slot, and the bound
        // keeps the search finite even if there was none.
        for _ in 0..slots.len() {
            match slots[slot] {
                EMPTY => return None,
                row if self.texts.get(row) == name => return Some(R::at(row)),
                _ => slot = (slot + 1) & mask,
            }
        }
        None
    }
}
