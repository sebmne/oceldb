//! Subsets `S ⊆ X`.

use std::ops::{BitAnd, BitOr, Not};

use super::{Interval, Key};

/// A subset of `X`, with one bit for each element of `X`.
pub(crate) struct Set<X> {
    /// Bits beyond the last element are zero.
    words: Vec<u64>,
    /// The whole set `X`, which gives it a complement.
    whole: Interval<X>,
}

impl<X> Set<X> {
    /// These elements of `X`, in any order and with repetitions.
    pub(crate) fn of(whole: Interval<X>, elements: impl IntoIterator<Item = Key<X>>) -> Self {
        let mut words = vec![0; whole.len().div_ceil(64)];
        for x in elements {
            words[x.index() / 64] |= 1 << (x.pos() % 64);
        }
        Self { words, whole }
    }

    /// The elements of `X` that pass a test.
    pub(super) fn such_that(whole: Interval<X>, test: impl Fn(Key<X>) -> bool) -> Self {
        let [words] = words(whole, |x| [test(x)]);
        Self { words, whole }
    }

    /// The elements for which a test is true, and those for which it is
    /// false.
    pub(super) fn split(whole: Interval<X>, test: impl Fn(Key<X>) -> Option<bool>) -> (Self, Self) {
        let sides = |answer| [answer == Some(true), answer == Some(false)];
        let sides = words(whole, |x| sides(test(x)));
        let [yes, no] = sides.map(|words| Self { words, whole });
        (yes, no)
    }

    /// The whole set `X`.
    pub(crate) fn whole(&self) -> Interval<X> {
        self.whole
    }

    /// `x ∈ S`
    #[inline]
    pub(crate) fn contains(&self, x: Key<X>) -> bool {
        self.words[x.index() / 64] >> (x.pos() % 64) & 1 == 1
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.words.iter().all(|&word| word == 0)
    }

    /// The elements in the order of the log.
    pub(crate) fn iter(&self) -> impl Iterator<Item = Key<X>> {
        (0u32..).zip(&self.words).flat_map(|(i, &word)| {
            // Clearing the lowest set bit leads to the next element.
            let rest = |&w: &u64| Some(w & (w - 1)).filter(|&w| w != 0);
            std::iter::successors(Some(word).filter(|&w| w != 0), rest)
                .map(move |w| Key::at(64 * i + w.trailing_zeros()))
        })
    }

    /// The same places, seen as those of another set.
    pub(crate) fn cast<Y>(self) -> Set<Y> {
        let whole = self.whole.cast();
        let words = self.words;
        Set { words, whole }
    }

    fn zip(mut self, other: &Self, combine: impl Fn(u64, u64) -> u64) -> Self {
        assert_eq!(
            self.whole.len(),
            other.whole.len(),
            "sets of different logs"
        );
        for (a, b) in self.words.iter_mut().zip(&other.words) {
            *a = combine(*a, *b);
        }
        self
    }
}

/// One bit for each element and each of `N` tests, 64 elements at a time.
fn words<X, const N: usize>(
    whole: Interval<X>,
    tests: impl Fn(Key<X>) -> [bool; N],
) -> [Vec<u64>; N] {
    let count = whole.len();
    let mut words = std::array::from_fn(|_| Vec::with_capacity(count.div_ceil(64)));
    for start in (0..count).step_by(64) {
        let mut word = [0; N];
        for x in start..count.min(start + 64) {
            let answers = tests(Key::at(x as u32));
            for (word, answer) in word.iter_mut().zip(answers) {
                *word |= u64::from(answer) << (x % 64);
            }
        }
        for (words, word) in words.iter_mut().zip(word) {
            words.push(word);
        }
    }
    words
}

impl<X> Clone for Set<X> {
    fn clone(&self) -> Self {
        let (words, whole) = (self.words.clone(), self.whole);
        Self { words, whole }
    }
}

/// `S ∩ T`
impl<X> BitAnd<&Self> for Set<X> {
    type Output = Self;

    fn bitand(self, other: &Self) -> Self {
        self.zip(other, |a, b| a & b)
    }
}

/// `S ∪ T`
impl<X> BitOr<&Self> for Set<X> {
    type Output = Self;

    fn bitor(self, other: &Self) -> Self {
        self.zip(other, |a, b| a | b)
    }
}

/// `X ∖ S`
impl<X> Not for Set<X> {
    type Output = Self;

    fn not(mut self) -> Self {
        for word in &mut self.words {
            *word = !*word;
        }
        if let Some(last) = self.words.last_mut() {
            *last &= u64::MAX >> (self.whole.len().wrapping_neg() % 64);
        }
        self
    }
}
