//! Conditions that can be true, false or unknown.

use std::ops::{BitAnd, BitOr, Not};

use super::{Interval, Key, Set};

/// The elements for which a condition is true and those for which it is
/// false. It is unknown for the others, because a value is missing.
pub(crate) struct Truth<X> {
    pub(crate) yes: Set<X>,
    pub(crate) no: Set<X>,
}

impl<X> Truth<X> {
    /// Asks each element of a whole set.
    pub(crate) fn of(whole: Interval<X>, test: impl Fn(Key<X>) -> Option<bool>) -> Self {
        let (yes, no) = Set::split(whole, test);
        Self { yes, no }
    }

    /// Whether an element is in the set, which is never unknown.
    pub(crate) fn member(yes: Set<X>) -> Self {
        let no = !yes.clone();
        Self { yes, no }
    }

    /// The answer for this element.
    pub(crate) fn get(&self, x: Key<X>) -> Option<bool> {
        let yes = self.yes.contains(x);
        (yes || self.no.contains(x)).then_some(yes)
    }

    /// The same places, seen as those of another set.
    pub(crate) fn cast<Y>(self) -> Truth<Y> {
        let (yes, no) = (self.yes.cast(), self.no.cast());
        Truth { yes, no }
    }
}

impl<X> Clone for Truth<X> {
    fn clone(&self) -> Self {
        let (yes, no) = (self.yes.clone(), self.no.clone());
        Self { yes, no }
    }
}

impl<X> Not for Truth<X> {
    type Output = Self;

    fn not(self) -> Self {
        let Self { yes, no } = self;
        Self { yes: no, no: yes }
    }
}

impl<X> BitAnd for Truth<X> {
    type Output = Self;

    fn bitand(self, other: Self) -> Self {
        let (yes, no) = (self.yes & &other.yes, self.no | &other.no);
        Self { yes, no }
    }
}

impl<X> BitOr for Truth<X> {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        !(!self & !other)
    }
}
