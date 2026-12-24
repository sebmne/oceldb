//! Functions between the sets of a log.

use std::io;
use std::marker::PhantomData;
use std::ops::{Deref, Range};
use std::path::Path;

use bytemuck::{Pod, TransparentWrapper};

use super::{Form, Interval, Key, Selection};
use crate::store::{Column, NONE, NameIndex, Strings, VERIFY, invalid};
use crate::{DataType, EffectiveTime, Timestamp};

/// A function `f: X → Y` between two sets, with its fibres.
#[derive(TransparentWrapper)]
#[repr(transparent)]
#[transparent(Files)]
pub(crate) struct Func<X, Y> {
    files: Files,
    sorts: PhantomData<fn(X) -> Y>,
}

/// The files of a function, which do not say what its sets are.
struct Files {
    /// `f(x)` for each `x`.
    values: Column<u32>,
    /// Where the fibre of each `y` starts, and where the last one ends.
    offsets: Column<u32>,
    /// The elements of `X`, one fibre after the other. A monotone function
    /// needs none, because its fibres are intervals.
    members: Option<Column<u32>>,
    /// `f(x)` in the order of the members of the other function on `X`.
    /// This only makes [`Fibre::with`] faster.
    along: Option<Column<u32>>,
}

impl<X, Y> Func<X, Y> {
    /// Maps the files `f`, `f.offsets` and `f.members`.
    pub(super) fn open(f: &Path, x: Interval<X>, y: Interval<Y>) -> io::Result<Self> {
        let members = Column::open(&f.with_extension("members"))?;
        Self::with_members(f, x, y, Some(members))
    }

    fn with_members(
        path: &Path,
        x: Interval<X>,
        y: Interval<Y>,
        members: Option<Column<u32>>,
    ) -> io::Result<Self> {
        let files = Files {
            values: Column::open(path)?,
            offsets: Column::open(&path.with_extension("offsets"))?,
            members,
            along: None,
        };
        let members = files.members.as_ref().map_or(x.len(), Column::len);
        let lengths = [files.values.len(), files.offsets.len(), members];
        let f = Self::wrap(files);
        if lengths != [x.len(), y.len() + 1, x.len()] || (VERIFY && !f.is_consistent()) {
            return Err(invalid(path, "not a function between its sets"));
        }
        Ok(f)
    }

    /// Every fibre holds the elements that lead to it, in ascending order.
    /// Together they are as many as `X` has.
    fn is_consistent(&self) -> bool {
        let Files {
            offsets, members, ..
        } = &self.files;
        let (offsets, count) = (offsets.as_slice(), self.domain().len());
        let is_in_fibre = |y: Key<Y>, x: Key<X>| x.index() < count && self.of(x) == y;
        (offsets[0], offsets[offsets.len() - 1] as usize) == (0, count)
            && offsets.is_sorted()
            && members.iter().all(|members| members.len() == count)
            && self.codomain().iter().all(|y| {
                let mut fibre = self.fibre(y);
                fibre.clone().is_sorted_by_key(Key::pos) && fibre.all(|x| is_in_fibre(y, x))
            })
    }

    /// `X`
    pub(crate) fn domain(&self) -> Interval<X> {
        Interval::first(self.files.values.len())
    }

    /// `Y`
    pub(crate) fn codomain(&self) -> Interval<Y> {
        Interval::first(self.files.offsets.len() - 1)
    }

    /// `f(x)`
    #[inline(always)]
    pub(crate) fn of(&self, x: Key<X>) -> Key<Y> {
        Key::at(self.files.values.as_slice()[x.index()])
    }

    /// `f⁻¹({y})`, in the order of the log.
    #[inline]
    pub(crate) fn fibre(&self, y: Key<Y>) -> Fibre<'_, X> {
        let offsets = self.files.offsets.as_slice();
        let members = self.files.members.as_ref().map(Column::as_slice);
        Fibre::new(offsets[y.index()]..offsets[y.index() + 1], members)
    }

    /// The same, but each element together with `f(x)`, which is always `y`.
    #[inline]
    pub(crate) fn fibre_with_end(&self, y: Key<Y>) -> With<'_, X, Y> {
        With {
            fibre: self.fibre(y),
            ends: Ends::Same(y),
        }
    }

    /// `f[S] = { f(x) : x ∈ S }`
    pub(crate) fn image<S: Selection<X>>(&self, s: &S) -> <S::Form as Form>::Of<Y> {
        s.image(self)
    }

    /// `f⁻¹[S] = { x : f(x) ∈ S }`
    pub(crate) fn preimage<S: Selection<Y>>(&self, s: &S) -> <S::Form as Form>::Of<X> {
        s.preimage(self)
    }

    /// The same function, seen as one between other sets. This is for code
    /// that does not know its sets before it runs.
    pub(crate) fn cast<V, W>(&self) -> &Func<V, W> {
        Func::wrap_ref(Self::peel_ref(self))
    }
}

/// A function that never decreases: `x ≤ y` implies `f(x) ≤ f(y)`.
///
/// It is still a function, so everything above works as well. In addition,
/// the preimage of an interval is an interval.
pub(crate) struct Monotone<X, Y>(Func<X, Y>);

impl<X, Y> Deref for Monotone<X, Y> {
    type Target = Func<X, Y>;

    #[inline(always)]
    fn deref(&self) -> &Func<X, Y> {
        &self.0
    }
}

impl<X, Y> Monotone<X, Y> {
    /// Maps the files `f` and `f.offsets`.
    pub(super) fn open(f: &Path, x: Interval<X>, y: Interval<Y>) -> io::Result<Self> {
        Func::with_members(f, x, y, None).map(Self)
    }

    /// Adds the file that holds this function in the order of the fibres
    /// of `g`, so that reading both does not jump through memory.
    pub(super) fn along<Z>(mut self, path: &Path, g: &Func<X, Z>) -> io::Result<Self> {
        let along = Column::open(path)?;
        let members = g.files.members.iter().flat_map(Column::as_slice);
        let values = members.map(|&x| self.of(Key::at(x)).pos());
        if along.len() != self.domain().len()
            || (VERIFY && !values.eq(along.as_slice().iter().copied()))
        {
            return Err(invalid(path, "not a copy of the function"));
        }
        self.0.files.along = Some(along);
        Ok(self)
    }

    /// `{ x : f(x) ∈ I }`
    #[inline]
    pub(crate) fn interval(&self, of: impl Into<Interval<Y>>) -> Interval<X> {
        let Range { start, end } = of.into().range();
        let offsets = self.files.offsets.as_slice();
        Interval::new(offsets[start as usize]..offsets[end as usize])
    }
}

/// The elements that a function takes to one `y`, in the order of the log.
pub(crate) struct Fibre<'a, X> {
    /// Places in `members`, or the elements themselves.
    next: u32,
    end: u32,
    members: Option<&'a [u32]>,
    sort: PhantomData<fn() -> X>,
}

impl<'a, X> Fibre<'a, X> {
    #[inline]
    pub(super) fn new(Range { start, end }: Range<u32>, members: Option<&'a [u32]>) -> Self {
        let (next, sort) = (start, PhantomData);
        Self {
            next,
            end,
            members,
            sort,
        }
    }

    #[inline(always)]
    fn get(&self, place: u32) -> Key<X> {
        Key::at(
            self.members
                .map_or(place, |members| members[place as usize]),
        )
    }

    /// The elements that also lie in an interval. The others are not read,
    /// except for a few to find its ends.
    pub(crate) fn within(self, interval: Interval<X>) -> Self {
        let Range { start, end } = interval.range();
        let places = Interval::<X>::new(self.next..self.end);
        let (_, rest) = places.cut(|i| self.get(i.pos()).pos() < start);
        let (inside, _) = rest.cut(|i| self.get(i.pos()).pos() < end);
        Self::new(inside.range(), self.members)
    }

    /// Each element together with `g(x)`.
    ///
    /// The same as asking `g` for each of them, but it reads memory in
    /// order. For the fibres of a function that is not monotone, the log has
    /// to store `g` along them, as it does for `event` and `source`.
    #[inline]
    pub(crate) fn with<Y>(self, g: &'a Func<X, Y>) -> With<'a, X, Y> {
        let values = match (self.members, &g.files.along) {
            (None, _) => &g.files.values,
            (Some(_), Some(along)) => along,
            (Some(_), None) => panic!("not stored along these fibres"),
        };
        With {
            ends: Ends::Each(values.as_slice()),
            fibre: self,
        }
    }
}

impl<X> Clone for Fibre<'_, X> {
    fn clone(&self) -> Self {
        Self::new(self.next..self.end, self.members)
    }
}

impl<X> Iterator for Fibre<'_, X> {
    type Item = Key<X>;

    #[inline]
    fn next(&mut self) -> Option<Key<X>> {
        if self.next >= self.end {
            return None;
        }
        let place = self.next;
        self.next += 1;
        Some(self.get(place))
    }

    /// Does not read the elements in between.
    #[inline]
    fn nth(&mut self, n: usize) -> Option<Key<X>> {
        if n >= self.len() {
            self.next = self.end;
            return None;
        }
        self.next += n as u32;
        self.next()
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let count = (self.end - self.next) as usize;
        (count, Some(count))
    }
}

impl<X> ExactSizeIterator for Fibre<'_, X> {}

/// See [`Fibre::with`].
pub(crate) struct With<'a, X, Y> {
    fibre: Fibre<'a, X>,
    ends: Ends<'a, Y>,
}

enum Ends<'a, Y> {
    /// `g(x)` at the place of each element.
    Each(&'a [u32]),
    /// The same for all elements.
    Same(Key<Y>),
}

impl<X, Y> Iterator for With<'_, X, Y> {
    type Item = (Key<X>, Key<Y>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let place = self.fibre.next;
        let x = self.fibre.next()?;
        let end = match self.ends {
            Ends::Each(values) => Key::at(values[place as usize]),
            Ends::Same(y) => y,
        };
        Some((x, end))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.fibre.size_hint()
    }
}

/// A function that is only read forwards, such as `time: E → I`. The log
/// stores no fibres for it.
pub(crate) struct Data<X, D: Stored> {
    values: Column<D::File>,
    sort: PhantomData<fn(X) -> D>,
}

impl<X, D: Stored> Data<X, D> {
    pub(super) fn open(path: &Path, x: Interval<X>) -> io::Result<Self> {
        let values = Column::<D::File>::open(path)?;
        let is_valid = || values.as_slice().iter().all(|&value| D::is_valid(value));
        if values.len() != x.len() || !is_valid() {
            return Err(invalid(path, "not a function on its set"));
        }
        let sort = PhantomData;
        Ok(Self { values, sort })
    }

    /// `f(x)`
    #[inline(always)]
    pub(crate) fn of(&self, x: Key<X>) -> D {
        D::read(self.values.as_slice()[x.index()])
    }

    /// The values for an interval, as they are in the file.
    #[inline]
    pub(super) fn slice(&self, x: Interval<X>) -> &[D::File] {
        let Range { start, end } = x.range();
        &self.values.as_slice()[start as usize..end as usize]
    }
}

/// How the values of a function are written to its file.
pub(crate) trait Stored {
    type File: Pod;

    fn read(value: Self::File) -> Self;

    fn is_valid(_: Self::File) -> bool {
        true
    }
}

impl Stored for Timestamp {
    type File = i64;

    #[inline(always)]
    fn read(micros: i64) -> Self {
        Self::from_unix_micros(micros)
    }
}

/// `−∞` is the smallest number.
impl Stored for EffectiveTime {
    type File = i64;

    #[inline(always)]
    fn read(micros: i64) -> Self {
        match micros {
            i64::MIN => Self::Initial,
            _ => Self::At(Timestamp::from_unix_micros(micros)),
        }
    }
}

impl Stored for DataType {
    type File = u8;

    #[inline(always)]
    fn read(tag: u8) -> Self {
        Self::ALL[tag as usize]
    }

    fn is_valid(tag: u8) -> bool {
        (tag as usize) < Self::ALL.len()
    }
}

impl<Y> Stored for Key<Y> {
    type File = u32;

    #[inline(always)]
    fn read(pos: u32) -> Self {
        Self::at(pos)
    }
}

/// `⊥` is [`NONE`].
impl<Y> Stored for Option<Key<Y>> {
    type File = u32;

    #[inline(always)]
    fn read(pos: u32) -> Self {
        (pos != NONE).then(|| Key::at(pos))
    }
}

/// An injective function into texts, `X → S`. It can be read backwards.
pub(crate) struct Names<X> {
    texts: Strings,
    index: NameIndex,
    sort: PhantomData<fn() -> X>,
}

impl<X> Names<X> {
    /// Maps the files `name.offsets`, `name.bytes` and `name.index`.
    pub(super) fn open(dir: &Path, name: &str) -> io::Result<Self> {
        let path = dir.join(name).with_extension("index");
        let (texts, index) = (Strings::open(dir, name)?, NameIndex::open(&path)?);
        if VERIFY {
            index.check(&texts, &path)?;
        }
        let sort = PhantomData;
        Ok(Self { texts, index, sort })
    }

    /// `X`
    pub(crate) fn domain(&self) -> Interval<X> {
        Interval::first(self.texts.len())
    }

    /// The name of `x`.
    #[inline]
    pub(crate) fn of(&self, x: Key<X>) -> &str {
        self.texts.get(x.pos())
    }

    /// The element with this name.
    #[inline]
    pub(crate) fn find(&self, name: &str) -> Option<Key<X>> {
        self.index.find(&self.texts, name).map(Key::at)
    }
}
