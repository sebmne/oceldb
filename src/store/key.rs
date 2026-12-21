//! Represent each sort of the OCEL model with its own key type.
//!
//! A [`Key`] is a position in a whole set. A [`Rank`] is a position within
//! one owner. For example, the fifth event in the log can be the second
//! event of its activity. The first position addresses the event columns,
//! the second addresses that activity's field blocks.
//!
//! Marker types distinguish events, objects and other sorts at compile
//! time without adding data to a key. They do not identify a snapshot.
//! The public handles carry that identity separately.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::ops::Range;

/// Activities, A.
pub(crate) enum A {}
/// Object types, T.
pub(crate) enum T {}
/// Events, E.
pub(crate) enum E {}
/// Objects, O.
pub(crate) enum O {}
/// Event–object links, L.
pub(crate) enum L {}
/// Object–object relations, R.
pub(crate) enum R {}
/// Interned qualifier texts, Q.
pub(crate) enum Q {}
/// Event fields, F_E.
pub(crate) enum FE {}
/// Object fields, F_O.
pub(crate) enum FO {}

/// An element of sort `X`.
pub(crate) struct Key<X> {
    pos: u32,
    sort: PhantomData<fn() -> X>,
}

impl<X> Key<X> {
    /// Wraps a global position from the column or index for sort `X`.
    #[inline(always)]
    pub(super) const fn at(pos: u32) -> Self {
        Self {
            pos,
            sort: PhantomData,
        }
    }

    /// Returns the global position used by the source columns of `X`.
    #[inline(always)]
    pub(crate) const fn pos(self) -> u32 {
        self.pos
    }
}

/// The place of an element of sort `X` within its type.
pub(crate) struct Rank<X> {
    rank: u32,
    sort: PhantomData<fn() -> X>,
}

impl<X> Rank<X> {
    /// Wraps a zero-based position within the record's activity or object type.
    #[inline(always)]
    pub(super) const fn at(rank: u32) -> Self {
        Self {
            rank,
            sort: PhantomData,
        }
    }

    /// Returns the local offset used to address a field's block.
    #[inline(always)]
    pub(super) const fn get(self) -> u32 {
        self.rank
    }
}

// Written out, because derive would ask the same of the sort `X`.
/// Implements value semantics on the numeric position without trait bounds on the marker.
macro_rules! plain {
    ($name:ident, $field:ident) => {
        impl<X> Clone for $name<X> {
            #[inline(always)]
            fn clone(&self) -> Self {
                *self
            }
        }
        impl<X> Copy for $name<X> {}
        impl<X> PartialEq for $name<X> {
            #[inline(always)]
            fn eq(&self, other: &Self) -> bool {
                self.$field == other.$field
            }
        }
        impl<X> Eq for $name<X> {}
        impl<X> Hash for $name<X> {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.$field.hash(state)
            }
        }
        impl<X> fmt::Debug for $name<X> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.$field)
            }
        }
    };
}
plain!(Key, pos);
plain!(Rank, rank);

/// Keys of one sort: `next..end`, either directly or as indexes into
/// `members`. One struct for both, so a loop over it has no enum to match.
pub(crate) struct Keys<'a, X> {
    next: u32,
    end: u32,
    members: Option<&'a [u32]>,
    sort: PhantomData<fn() -> X>,
}

impl<'a, X> Keys<'a, X> {
    /// Visits a range of keys directly or through a stored member permutation.
    ///
    /// With a permutation the range addresses its entries. A key read from
    /// those entries still refers to the original set.
    #[inline]
    pub(super) fn new(range: Range<u32>, members: Option<&'a [u32]>) -> Self {
        Keys {
            next: range.start,
            end: range.end,
            members,
            sort: PhantomData,
        }
    }

    #[inline]
    fn key_at(&self, i: u32) -> Key<X> {
        Key::at(self.members.map_or(i, |members| members[i as usize]))
    }

    /// Binary search over the remaining keys, including indirect fibres.
    /// The predicate must be true for a prefix and false thereafter.
    pub(crate) fn split_at_partition(
        &self,
        mut predicate: impl FnMut(Key<X>) -> bool,
    ) -> (Self, Self) {
        let (mut lo, mut hi) = (self.next, self.end);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if predicate(self.key_at(mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (
            Self::new(self.next..lo, self.members),
            Self::new(lo..self.end, self.members),
        )
    }
}

impl<X> Clone for Keys<'_, X> {
    fn clone(&self) -> Self {
        Self::new(self.next..self.end, self.members)
    }
}

impl<X> Iterator for Keys<'_, X> {
    type Item = Key<X>;

    #[inline]
    fn next(&mut self) -> Option<Key<X>> {
        if self.next >= self.end {
            return None;
        }
        let i = self.next;
        self.next += 1;
        Some(self.key_at(i))
    }

    /// Advances in constant time without touching the skipped member positions.
    #[inline]
    fn nth(&mut self, n: usize) -> Option<Key<X>> {
        let left = (self.end - self.next) as usize;
        if n >= left {
            self.next = self.end;
            return None;
        }
        self.next += n as u32;
        self.next()
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = (self.end - self.next) as usize;
        (n, Some(n))
    }
}

impl<X> ExactSizeIterator for Keys<'_, X> {}
