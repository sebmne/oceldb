//! The records that a path has reached.

use super::Set;

/// Distinct records of one kind.
#[derive(Clone)]
pub(super) enum Records {
    /// All rows of a table with this many.
    All(u32),
    /// In ascending order.
    Few(Vec<u32>),
    Many(Set),
}

impl Records {
    /// Any records, in any order and with repetitions.
    pub(super) fn few(mut records: Vec<u32>) -> Self {
        records.sort_unstable();
        records.dedup();
        Self::Few(records)
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::All(count) => *count as usize,
            Self::Few(few) => few.len(),
            Self::Many(set) => set.len(),
        }
    }

    #[inline]
    pub(super) fn contains(&self, x: u32) -> bool {
        match self {
            Self::All(_) => true,
            Self::Few(few) => few.binary_search(&x).is_ok(),
            Self::Many(set) => set.contains(x),
        }
    }

    #[inline]
    pub(super) fn for_each(&self, visit: impl FnMut(u32)) {
        match self {
            Self::All(count) => (0..*count).for_each(visit),
            Self::Few(few) => few.iter().copied().for_each(visit),
            Self::Many(set) => set.iter().for_each(visit),
        }
    }

    pub(super) fn retain(self, mut test: impl FnMut(u32) -> bool) -> Self {
        match self {
            Self::All(count) => Self::Many(Set::such_that(count as usize, test)),
            Self::Few(mut few) => {
                few.retain(|&x| test(x));
                Self::Few(few)
            }
            Self::Many(mut set) => {
                set.retain(test);
                Self::Many(set)
            }
        }
    }

    pub(super) fn to_vec(&self) -> Vec<u32> {
        let mut records = Vec::with_capacity(self.len());
        self.for_each(|x| records.push(x));
        records
    }

    /// A set of rows from a table of this size.
    pub(super) fn into_set(self, size: usize) -> Set {
        match self {
            Self::All(_) => Set::full(size),
            Self::Few(few) => Set::of(size, few),
            Self::Many(set) => set,
        }
    }
}
