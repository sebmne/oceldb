//! Subsets of the rows of one table.

use std::ops::{BitAnd, BitOr, Not};

/// One bit for each row of a table.
#[derive(Clone)]
pub(crate) struct Set {
    /// Bits beyond the last row are zero.
    words: Vec<u64>,
    /// The number of rows of the table, which gives the set a complement.
    size: usize,
}

impl Set {
    pub(crate) fn empty(size: usize) -> Self {
        let words = vec![0; size.div_ceil(64)];
        Self { words, size }
    }

    pub(crate) fn full(size: usize) -> Self {
        !Self::empty(size)
    }

    /// These rows, in any order and with repetitions.
    pub(crate) fn of(size: usize, rows: impl IntoIterator<Item = u32>) -> Self {
        let mut set = Self::empty(size);
        rows.into_iter().for_each(|x| set.insert(x));
        set
    }

    /// The rows that pass a test.
    pub(crate) fn such_that(size: usize, mut test: impl FnMut(u32) -> bool) -> Self {
        let word = |start: usize| {
            let rows = start..size.min(start + 64);
            rows.fold(0, |word, x| word | u64::from(test(x as u32)) << (x % 64))
        };
        let words = (0..size).step_by(64).map(word).collect();
        Self { words, size }
    }

    /// The number of rows of the table, in the set or not.
    pub(crate) fn size(&self) -> usize {
        self.size
    }

    pub(crate) fn len(&self) -> usize {
        self.words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum()
    }

    #[inline]
    pub(crate) fn contains(&self, x: u32) -> bool {
        self.words[x as usize / 64] >> (x % 64) & 1 == 1
    }

    #[inline]
    pub(crate) fn insert(&mut self, x: u32) {
        self.words[x as usize / 64] |= 1 << (x % 64);
    }

    /// Removes the rows that do not pass a test.
    pub(crate) fn retain(&mut self, mut test: impl FnMut(u32) -> bool) {
        for (i, word) in (0u32..).zip(&mut self.words) {
            for bit in bits(*word) {
                if !test(64 * i + bit) {
                    *word &= !(1 << bit);
                }
            }
        }
    }

    /// The rows in the order of the table.
    pub(crate) fn iter(&self) -> impl Iterator<Item = u32> {
        let words = (0u32..).zip(&self.words);
        words.flat_map(|(i, &word)| bits(word).map(move |bit| 64 * i + bit))
    }

    fn zip(mut self, other: &Self, combine: impl Fn(u64, u64) -> u64) -> Self {
        assert_eq!(self.size, other.size, "sets of different tables");
        for (a, b) in self.words.iter_mut().zip(&other.words) {
            *a = combine(*a, *b);
        }
        self
    }
}

/// The places of the bits that are set, from the lowest to the highest.
#[inline]
fn bits(mut word: u64) -> impl Iterator<Item = u32> {
    std::iter::from_fn(move || {
        let bit = (word != 0).then(|| word.trailing_zeros())?;
        word &= word - 1;
        Some(bit)
    })
}

impl BitAnd<&Self> for Set {
    type Output = Self;

    fn bitand(self, other: &Self) -> Self {
        self.zip(other, |a, b| a & b)
    }
}

impl BitOr<&Self> for Set {
    type Output = Self;

    fn bitor(self, other: &Self) -> Self {
        self.zip(other, |a, b| a | b)
    }
}

/// The other rows of the table.
impl Not for Set {
    type Output = Self;

    fn not(mut self) -> Self {
        for word in &mut self.words {
            *word = !*word;
        }
        if let Some(last) = self.words.last_mut() {
            *last &= u64::MAX >> (self.size.wrapping_neg() % 64);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::Set;

    /// Tables that end before, at and after the end of a word.
    #[test]
    fn operations_match_their_definitions_across_word_boundaries() {
        for size in [0, 1, 63, 64, 65, 128, 130] {
            let rows = || 0..size as u32;
            let (two, three) = (|x: u32| x.is_multiple_of(2), |x: u32| x.is_multiple_of(3));
            let (a, b) = (
                Set::such_that(size, two),
                Set::of(size, rows().filter(|&x| three(x))),
            );
            let same = |set: &Set, test: &dyn Fn(u32) -> bool| {
                let expected: Vec<u32> = rows().filter(|&x| test(x)).collect();
                assert_eq!(set.iter().collect::<Vec<_>>(), expected);
                assert_eq!(set.len(), expected.len());
                assert!(rows().all(|x| set.contains(x) == test(x)));
            };
            same(&a, &two);
            same(&b, &three);
            same(&!a.clone(), &|x| !two(x));
            same(&(a.clone() & &b), &|x| two(x) && three(x));
            same(&(a.clone() | &b), &|x| two(x) || three(x));
            same(&Set::empty(size), &|_| false);
            same(&Set::full(size), &|_| true);
            let mut kept = a;
            kept.retain(three);
            same(&kept, &|x| two(x) && three(x));
        }
    }
}
