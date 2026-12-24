//! Which start reaches which element.

use rapidhash::RapidHashSet;

use super::select::Each;
use super::{Func, Interval, Key, Selection, Set};

/// The most pairs that a step should lead to at once, about 2 MB.
const MOST_PAIRS: usize = 1 << 18;

/// A relation `r ⊆ W × X`: the elements of `X` that each start in `W`
/// reaches.
pub(crate) struct Relation<W, X> {
    /// Ordered by start and without duplicates.
    pairs: Vec<(Key<W>, Key<X>)>,
}

impl<W, X> Relation<W, X> {
    /// Any pairs.
    pub(crate) fn of(pairs: impl IntoIterator<Item = (Key<W>, Key<X>)>) -> Self {
        let mut pairs: Vec<_> = pairs.into_iter().collect();
        pairs.sort_unstable_by_key(|&(w, x)| (w.pos(), x.pos()));
        pairs.dedup();
        Self { pairs }
    }

    /// Splits the graph of a function `W → X` into blocks, because following
    /// all of it at once can need too much memory.
    pub(crate) fn blocks(
        mut graph: impl Iterator<Item = (Key<W>, Key<X>)>,
    ) -> impl Iterator<Item = Self> {
        std::iter::from_fn(move || {
            let pairs: Vec<_> = graph.by_ref().take(1024).collect();
            (!pairs.is_empty()).then_some(Self { pairs })
        })
    }

    /// Cuts off the last starts if a step would lead to too many pairs. It
    /// leads from each `x` to `size(x)` elements. The first start always
    /// stays, because on its own it reaches each element only once.
    pub(crate) fn cut(&mut self, size: impl Fn(Key<X>) -> usize) -> Option<Self> {
        let (mut total, mut end) = (0, 0);
        for group in self.pairs.chunk_by(|a, b| a.0 == b.0) {
            total += group.iter().map(|&(_, x)| size(x)).sum::<usize>();
            if total > MOST_PAIRS && end > 0 {
                let pairs = self.pairs.split_off(end);
                return Some(Self { pairs });
            }
            end += group.len();
        }
        None
    }

    pub(crate) fn as_slice(&self) -> &[(Key<W>, Key<X>)] {
        &self.pairs
    }

    /// `{ w : |r(w)| ≥ 1 and p(|r(w)|) }`, the starts by the number of
    /// elements that they reach.
    pub(crate) fn starts(&self, number: impl Fn(usize) -> bool) -> impl Iterator<Item = Key<W>> {
        let groups = self.pairs.chunk_by(|a, b| a.0 == b.0);
        let passing = groups.filter(move |group| number(group.len()));
        passing.map(|group| group[0].0)
    }

    /// `{ (w, x) ∈ r : p(w, x) }`. The test sees the pairs in their order.
    pub(crate) fn such_that(mut self, mut test: impl FnMut(Key<W>, Key<X>) -> bool) -> Self {
        self.pairs.retain(|&(w, x)| test(w, x));
        self
    }

    /// `{ (w, v) : (w, f(v)) ∈ r, v ∈ I(w) }`, the preimage within an
    /// interval for each start. Elements outside of it are not read.
    pub(crate) fn preimage_within<V>(
        &self,
        f: &Func<V, X>,
        interval: impl Fn(Key<W>) -> Interval<V>,
    ) -> Relation<W, V> {
        let mut pairs = Vec::new();
        for group in self.pairs.chunk_by(|a, b| a.0 == b.0) {
            let interval = interval(group[0].0);
            for &(w, x) in group {
                pairs.extend(f.fibre(x).within(interval).map(|v| (w, v)));
            }
        }
        Relation { pairs }
    }
}

impl<W, X> Selection<X> for Relation<W, X> {
    type Form = Each<W>;

    fn image<Y>(&self, f: &Func<X, Y>) -> Relation<W, Y> {
        let mut pairs: Vec<_> = self.pairs.iter().map(|&(w, x)| (w, f.of(x))).collect();
        for group in pairs.chunk_by_mut(|a, b| a.0 == b.0) {
            group.sort_unstable_by_key(|&(_, y)| y.pos());
        }
        pairs.dedup();
        Relation { pairs }
    }

    fn preimage<V>(&self, f: &Func<V, X>) -> Relation<W, V> {
        let fibre = |&(w, x)| f.fibre(x).map(move |v| (w, v));
        let pairs = self.pairs.iter().flat_map(fibre).collect();
        Relation { pairs }
    }

    fn within(self, set: &Set<X>) -> Self {
        self.such_that(|_, x| set.contains(x))
    }

    fn closure(self, max: usize, step: impl Fn(Self) -> Self) -> Self {
        let mut reached = RapidHashSet::default();
        let mut new = self;
        for _ in 0..max {
            new = step(new).such_that(|w, x| reached.insert((w, x)));
            if new.pairs.is_empty() {
                break;
            }
        }
        Self::of(reached)
    }
}
