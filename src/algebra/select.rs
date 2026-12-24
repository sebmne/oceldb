//! One interface for sets, relations and ranks.
//!
//! Each of them gives every element of `X` something: yes or no, the starts
//! that reach it, or the highest rank that reaches it. The preimage under
//! `f` gives `x` what `f(x)` has. The image gives `y` what the elements of
//! its fibre have together.

use super::{Func, Ranks, Relation, Set};

/// A selection of elements of `X`.
pub(crate) trait Selection<X>: Sized {
    type Form: Form<Of<X> = Self>;

    /// `f[S]`, which reads as `f.image(&s)`.
    fn image<Y>(&self, f: &Func<X, Y>) -> <Self::Form as Form>::Of<Y>;

    /// `f⁻¹[S]`, which reads as `f.preimage(&s)`.
    fn preimage<W>(&self, f: &Func<W, X>) -> <Self::Form as Form>::Of<W>;

    /// `S ∩ T`
    fn within(self, set: &Set<X>) -> Self;

    /// `g[S] ∪ g[g[S]] ∪ …` with at most `max` steps. An element of `S` is
    /// only in it if a step leads back to it.
    fn closure(self, max: usize, step: impl Fn(Self) -> Self) -> Self;
}

/// The kind of a selection, for code that works on any kind.
pub(crate) trait Form {
    type Of<X>: Selection<X, Form = Self>;
}

/// All starts together, as a [`Set`].
pub(crate) enum Together {}

/// Each start on its own, as a [`Relation`].
pub(crate) struct Each<W>(W);

/// Only the best start, as [`Ranks`].
pub(crate) enum Best {}

impl Form for Together {
    type Of<X> = Set<X>;
}
impl<W> Form for Each<W> {
    type Of<X> = Relation<W, X>;
}
impl Form for Best {
    type Of<X> = Ranks<X>;
}

impl<X> Selection<X> for Set<X> {
    type Form = Together;

    fn image<Y>(&self, f: &Func<X, Y>) -> Set<Y> {
        Set::of(f.codomain(), self.iter().map(|x| f.of(x)))
    }

    fn preimage<W>(&self, f: &Func<W, X>) -> Set<W> {
        f.domain().such_that(|w| self.contains(f.of(w)))
    }

    fn within(self, set: &Set<X>) -> Self {
        self & set
    }

    fn closure(self, max: usize, step: impl Fn(Self) -> Self) -> Self {
        let mut reached = Set::of(self.whole(), []);
        let mut new = self;
        for _ in 0..max {
            new = step(new) & &!reached.clone();
            if new.is_empty() {
                break;
            }
            reached = reached | &new;
        }
        reached
    }
}
