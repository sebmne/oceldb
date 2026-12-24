//! The sets of a log as types, their elements, and runs of elements.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::ops::Range;

use super::{Fibre, Set};

/// Activities.
pub(crate) enum A {}
/// Object types.
pub(crate) enum T {}
/// Events, sorted by time.
pub(crate) enum E {}
/// Objects, sorted by type.
pub(crate) enum O {}
/// Links between an event and an object, sorted by event.
pub(crate) enum L {}
/// Relations between two objects, sorted by source.
pub(crate) enum R {}
/// Qualifiers of links and relations.
pub(crate) enum Q {}
/// Declared fields of activities, sorted by activity.
pub(crate) enum FE {}
/// Declared fields of object types, sorted by type.
pub(crate) enum FO {}
/// Assignments of a value to a field of an object, sorted by field, object
/// and time.
pub(crate) enum H {}

/// An element `x ∈ X` of one log.
pub(crate) struct Key<X> {
    pos: u32,
    sort: PhantomData<fn() -> X>,
}

impl<X> Key<X> {
    /// The element at this place in the order of the log.
    #[inline(always)]
    pub(crate) const fn at(pos: u32) -> Self {
        let sort = PhantomData;
        Self { pos, sort }
    }

    /// Its place in the order of the log.
    #[inline(always)]
    pub(crate) const fn pos(self) -> u32 {
        self.pos
    }

    /// The same place, for a slice.
    #[inline(always)]
    pub(crate) const fn index(self) -> usize {
        self.pos as usize
    }
}

// Written out, because derive would ask the same of the sort `X`.
impl<X> Clone for Key<X> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}
impl<X> Copy for Key<X> {}
impl<X> PartialEq for Key<X> {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        self.pos == other.pos
    }
}
impl<X> Eq for Key<X> {}
impl<X> Hash for Key<X> {
    fn hash<S: Hasher>(&self, state: &mut S) {
        self.pos.hash(state)
    }
}
impl<X> fmt::Debug for Key<X> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Key({})", self.pos)
    }
}

/// Consecutive elements of `X`, such as all events of one hour.
///
/// The whole set is an interval too. `log.events` is the set `E`.
#[derive(Debug)]
pub(crate) struct Interval<X> {
    start: u32,
    end: u32,
    sort: PhantomData<fn() -> X>,
}

impl<X> Interval<X> {
    /// The elements at these places.
    #[inline]
    pub(crate) fn new(Range { start, end }: Range<u32>) -> Self {
        let (end, sort) = (end.max(start), PhantomData);
        Self { start, end, sort }
    }

    /// A whole set with this many elements.
    #[inline]
    pub(crate) fn first(count: usize) -> Self {
        Self::new(0..count as u32)
    }

    #[inline]
    pub(crate) fn range(self) -> Range<u32> {
        self.start..self.end
    }

    /// `|X|`
    #[inline]
    pub(crate) fn len(self) -> usize {
        (self.end - self.start) as usize
    }

    #[inline]
    pub(crate) fn last(self) -> Option<Key<X>> {
        (self.start < self.end).then(|| Key::at(self.end - 1))
    }

    /// Each element, in the order of the log.
    #[inline]
    pub(crate) fn iter(self) -> Fibre<'static, X> {
        Fibre::new(self.range(), None)
    }

    /// The same places, seen as those of another set.
    #[inline]
    pub(crate) fn cast<Y>(self) -> Interval<Y> {
        Interval::new(self.range())
    }

    /// Cuts it where the test turns from true to false. It must not turn
    /// back, so a binary search finds the place.
    pub(crate) fn cut(self, test: impl Fn(Key<X>) -> bool) -> (Self, Self) {
        let Range { start, end } = self.range();
        let (mut low, mut high) = (start, end);
        while low < high {
            let middle = low + (high - low) / 2;
            match test(Key::at(middle)) {
                true => low = middle + 1,
                false => high = middle,
            }
        }
        (Self::new(start..low), Self::new(low..end))
    }

    /// The same elements as a [`Set`], if this is a whole set such as
    /// `log.events`.
    pub(crate) fn all(self) -> Set<X> {
        self.such_that(|_| true)
    }

    /// `{ x ∈ X : p(x) }`, if this is a whole set `X` such as `log.events`.
    pub(crate) fn such_that(self, test: impl Fn(Key<X>) -> bool) -> Set<X> {
        Set::such_that(self, test)
    }
}

impl<X> Clone for Interval<X> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<X> Copy for Interval<X> {}

/// `{x}`
impl<X> From<Key<X>> for Interval<X> {
    #[inline]
    fn from(x: Key<X>) -> Self {
        Self::new(x.pos..x.pos + 1)
    }
}
