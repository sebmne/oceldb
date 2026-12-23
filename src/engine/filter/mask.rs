//! A sequence of restrictions on a single record sort.

use std::marker::PhantomData;

use crate::engine::key_set::KeySet;
use crate::store::{E, Key, Keys, O, Snapshot};

/// Both masks use positions in the original snapshot. A link survives
/// when both endpoints survive, as does an object-to-object relation.
pub(super) struct Masks {
    pub(super) events: Mask<E>,
    pub(super) objects: Mask<O>,
}

impl Masks {
    pub(super) fn new(store: &Snapshot) -> Self {
        Self {
            events: Mask::all(store.events()),
            objects: Mask::all(store.objects()),
        }
    }
}

/// An unrestricted sort needs no allocation. Once a clause has run,
/// an empty set excludes every record.
pub(super) struct Mask<X> {
    allowed: Option<KeySet>,
    count: usize,
    sort: PhantomData<fn() -> X>,
}

impl<X> Mask<X> {
    /// Begin with the entire key space of this sort in the input snapshot.
    fn all(domain: Keys<'_, X>) -> Self {
        Self {
            allowed: None,
            count: domain.len(),
            sort: PhantomData,
        }
    }

    /// An unrestricted mask is empty only if its input sort is empty.
    pub(super) fn is_empty(&self) -> bool {
        self.count == 0 || self.allowed.as_ref().is_some_and(KeySet::is_empty)
    }

    /// Keys must come from the same snapshot as the mask.
    #[inline]
    pub(super) fn contains(&self, key: Key<X>) -> bool {
        debug_assert!((key.pos() as usize) < self.count);
        self.allowed
            .as_ref()
            .is_none_or(|set| set.contains(key.pos()))
    }

    /// Intersect with one clause evaluated on the original OCEL. Only
    /// final matches pass through the previous mask. Intermediate steps
    /// can still visit records excluded by an earlier clause.
    pub(super) fn restrict(&mut self, matches: impl IntoIterator<Item = Key<X>>) {
        // The clause has already been validated. An empty intersection
        // stays empty without consuming the traversal.
        if self.is_empty() {
            return;
        }

        let mut next = KeySet::default();
        for key in matches {
            if self.contains(key) {
                next.insert(key.pos(), self.count);
            }
        }
        self.allowed = Some(next);
    }
}
