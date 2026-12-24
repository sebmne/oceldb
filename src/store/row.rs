//! The rows of the tables, by their number.

use std::ops::Range;

use bytemuck::{Pod, Zeroable};

/// The number of a row in one table. Every column of the table has its value
/// for the row at this place.
pub(crate) trait Row: Pod + Ord {
    fn at(pos: u32) -> Self;
    fn pos(self) -> u32;

    /// The same number, for a slice.
    #[inline(always)]
    fn index(self) -> usize {
        self.pos() as usize
    }
}

/// One type for each table, so that a number cannot end up in the wrong one.
macro_rules! rows {
    ($($(#[$doc:meta])+ $name:ident;)+) => {$(
        $(#[$doc])+
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Pod, Zeroable)]
        #[repr(transparent)]
        pub(crate) struct $name(u32);

        impl Row for $name {
            #[inline(always)]
            fn at(pos: u32) -> Self {
                Self(pos)
            }

            #[inline(always)]
            fn pos(self) -> u32 {
                self.0
            }
        }
    )+};
}

rows! {
    /// An activity, in order of first mention.
    ActivityRow;
    /// An object type, in order of first mention.
    OTypeRow;
    /// A qualifier of links or relations.
    QualifierRow;
    /// An event. They are sorted by time.
    EventRow;
    /// An object. They are sorted by type.
    ObjectRow;
    /// A link between an event and an object. They are sorted by event.
    LinkRow;
    /// A relation between two objects. They are sorted by source.
    RelationRow;
    /// A declared field of an activity. They are sorted by activity.
    EventFieldRow;
    /// A declared field of an object type. They are sorted by type.
    ObjectFieldRow;
    /// A value that a field of an object gets at some time. They are sorted
    /// by field, object and time.
    ChangeRow;
}

/// Some rows of a table, in the order of the table.
pub(crate) struct Rows<'a, R> {
    /// Places in the list, or the rows themselves if there is none.
    places: Range<u32>,
    list: Option<&'a [R]>,
}

impl<R: Row> Rows<'_, R> {
    #[inline(always)]
    fn get(&self, place: u32) -> R {
        self.list.map_or(R::at(place), |list| list[place as usize])
    }
}

impl<R> Clone for Rows<'_, R> {
    fn clone(&self) -> Self {
        let (places, list) = (self.places.clone(), self.list);
        Self { places, list }
    }
}

impl<R: Row> From<Range<R>> for Rows<'_, R> {
    #[inline]
    fn from(range: Range<R>) -> Self {
        let places = range.start.pos()..range.end.pos();
        Self { places, list: None }
    }
}

impl<'a, R: Row> From<&'a [R]> for Rows<'a, R> {
    #[inline]
    fn from(list: &'a [R]) -> Self {
        let places = 0..list.len() as u32;
        let list = Some(list);
        Self { places, list }
    }
}

impl<R: Row> Iterator for Rows<'_, R> {
    type Item = R;

    #[inline]
    fn next(&mut self) -> Option<R> {
        let place = self.places.next()?;
        Some(self.get(place))
    }

    /// Does not read the rows in between.
    #[inline]
    fn nth(&mut self, n: usize) -> Option<R> {
        let place = self.places.nth(n)?;
        Some(self.get(place))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.places.size_hint()
    }
}

impl<R: Row> ExactSizeIterator for Rows<'_, R> {}

/// Some rows, each together with the row of another table that it refers to.
pub(crate) struct Pairs<'a, R, K> {
    places: Range<u32>,
    ends: Ends<'a, R, K>,
}

enum Ends<'a, R, K> {
    /// The places are the rows, and all refer to the same one.
    Same(K),
    /// The rows and the ones they refer to, at each place.
    Each(&'a [R], &'a [K]),
}

impl<'a, R: Row, K: Row> Pairs<'a, R, K> {
    #[inline]
    pub(super) fn same(rows: Range<R>, k: K) -> Self {
        let places = rows.start.pos()..rows.end.pos();
        let ends = Ends::Same(k);
        Self { places, ends }
    }

    #[inline]
    pub(super) fn each(places: Range<u32>, rows: &'a [R], others: &'a [K]) -> Self {
        let ends = Ends::Each(rows, others);
        Self { places, ends }
    }
}

impl<R: Row, K: Row> Iterator for Pairs<'_, R, K> {
    type Item = (R, K);

    #[inline]
    fn next(&mut self) -> Option<(R, K)> {
        let place = self.places.next()?;
        Some(match self.ends {
            Ends::Same(k) => (R::at(place), k),
            Ends::Each(rows, others) => (rows[place as usize], others[place as usize]),
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.places.size_hint()
    }
}
