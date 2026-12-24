//! The best start that reaches each element.

use super::select::Best;
use super::{Func, Interval, Key, Selection, Set};

/// The highest rank that reaches each element of `X`, if any does.
///
/// Events are numbered by time, so the highest event is the latest one.
pub(crate) struct Ranks<X> {
    /// Zero is no rank.
    ranks: Vec<u32>,
    whole: Interval<X>,
}

impl<X> Ranks<X> {
    /// Gives a rank above zero to each element of the set.
    pub(crate) fn of(set: &Set<X>, rank: impl Fn(Key<X>) -> u32) -> Self {
        let mut ranks = Self::none(set.whole());
        for x in set.iter() {
            ranks.ranks[x.index()] = rank(x);
        }
        ranks
    }

    fn none(whole: Interval<X>) -> Self {
        let ranks = vec![0; whole.len()];
        Self { ranks, whole }
    }

    pub(crate) fn get(&self, x: Key<X>) -> Option<u32> {
        Some(self.ranks[x.index()]).filter(|&rank| rank != 0)
    }
}

impl<X> Selection<X> for Ranks<X> {
    type Form = Best;

    fn image<Y>(&self, f: &Func<X, Y>) -> Ranks<Y> {
        let mut image = Ranks::none(f.codomain());
        for (x, &rank) in self.whole.iter().zip(&self.ranks) {
            let highest = &mut image.ranks[f.of(x).index()];
            *highest = rank.max(*highest);
        }
        image
    }

    fn preimage<W>(&self, f: &Func<W, X>) -> Ranks<W> {
        let rank = |w| self.ranks[f.of(w).index()];
        let (ranks, whole) = (f.domain().iter().map(rank).collect(), f.domain());
        Ranks { ranks, whole }
    }

    fn within(mut self, set: &Set<X>) -> Self {
        for (x, rank) in self.whole.iter().zip(&mut self.ranks) {
            if !set.contains(x) {
                *rank = 0;
            }
        }
        self
    }

    fn closure(self, max: usize, step: impl Fn(Self) -> Self) -> Self {
        let mut reached = Self::none(self.whole);
        let mut new = self;
        for _ in 0..max {
            new = step(new);
            let mut is_higher = false;
            // Only a higher rank can still change something.
            for (highest, rank) in reached.ranks.iter_mut().zip(&mut new.ranks) {
                match *rank > *highest {
                    true => (*highest, is_higher) = (*rank, true),
                    false => *rank = 0,
                }
            }
            if !is_higher {
                break;
            }
        }
        reached
    }
}
