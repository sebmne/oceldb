//! The columns of a table.

use std::marker::PhantomData;
use std::ops::Range;

use bytemuck::Pod;

use super::mapped::Mapped;
use super::row::Row;
use crate::{DataType, EffectiveTime, Timestamp};

/// One value for each row of a table.
pub(crate) struct Column<R, V: Stored> {
    values: Mapped<V::File>,
    row: PhantomData<fn(R)>,
}

impl<R: Row, V: Stored> Column<R, V> {
    pub(super) fn new(values: Mapped<V::File>) -> Self {
        let row = PhantomData;
        Self { values, row }
    }

    #[inline(always)]
    pub(crate) fn get(&self, row: R) -> V {
        V::read(self.values[row.index()])
    }

    /// All values as they are in the file.
    #[inline]
    pub(crate) fn as_slice(&self) -> &[V::File] {
        &self.values
    }

    /// The values of consecutive rows as they are in the file.
    #[inline]
    pub(crate) fn slice(&self, rows: Range<R>) -> &[V::File] {
        &self.values[rows.start.index()..rows.end.index()]
    }
}

/// How a value is stored in a column.
pub(crate) trait Stored {
    type File: Pod;

    fn read(value: Self::File) -> Self;

    #[inline(always)]
    fn is_valid(_: Self::File) -> bool {
        true
    }
}

impl<R: Row> Stored for R {
    type File = R;

    #[inline(always)]
    fn read(row: R) -> R {
        row
    }
}

/// Stands for no row, such as the qualifier of a link without one.
pub(super) const NONE: u32 = u32::MAX;

impl<R: Row> Stored for Option<R> {
    type File = u32;

    #[inline(always)]
    fn read(row: u32) -> Self {
        (row != NONE).then(|| R::at(row))
    }
}

impl Stored for Timestamp {
    type File = i64;

    #[inline(always)]
    fn read(micros: i64) -> Self {
        Self::from_unix_micros(micros)
    }
}

/// The initial value has the smallest time.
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

/// The rows of a table that belong to each row `K` of another table. The
/// table is sorted by it, so they lie next to each other.
pub(crate) struct Ranges<K, R> {
    /// Where the rows of each `K` start, and where the last ones end.
    offsets: Mapped<R>,
    key: PhantomData<fn(K)>,
}

impl<K: Row, R: Row> Ranges<K, R> {
    pub(super) fn new(offsets: Mapped<R>) -> Self {
        let key = PhantomData;
        Self { offsets, key }
    }

    #[inline(always)]
    pub(crate) fn get(&self, key: K) -> Range<R> {
        self.offsets[key.index()]..self.offsets[key.index() + 1]
    }

    /// Where the rows of each `K` start, and where the last ones end.
    #[inline]
    pub(crate) fn offsets(&self) -> &[R] {
        &self.offsets
    }
}

/// The same for a table that is not sorted by it.
pub(crate) struct Lists<K, R> {
    /// Where the rows of each `K` are in `rows`.
    offsets: Mapped<u32>,
    rows: Mapped<R>,
    key: PhantomData<fn(K)>,
}

impl<K: Row, R: Row> Lists<K, R> {
    pub(super) fn new(offsets: Mapped<u32>, rows: Mapped<R>) -> Self {
        let key = PhantomData;
        Self { offsets, rows, key }
    }

    /// Where the rows of `key` are in [`Self::rows`].
    #[inline(always)]
    pub(crate) fn places(&self, key: K) -> Range<u32> {
        self.offsets[key.index()]..self.offsets[key.index() + 1]
    }

    #[inline(always)]
    pub(crate) fn get(&self, key: K) -> &[R] {
        let Range { start, end } = self.places(key);
        &self.rows[start as usize..end as usize]
    }

    /// All rows of the table, one group after the other.
    #[inline]
    pub(crate) fn rows(&self) -> &[R] {
        &self.rows
    }

    #[inline]
    pub(crate) fn offsets(&self) -> &[u32] {
        &self.offsets
    }
}
