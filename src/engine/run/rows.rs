//! The records under test, with the way back to the records before them.

use crate::algebra::{Fibre, Interval, Key};
use crate::engine::path::Row;

/// Records that are tested together, one in each row.
///
/// Nested conditions and bound records build a chain. Each row knows the row
/// before it that led to it, so a condition can read both records.
pub(super) enum Rows<'a> {
    /// All records of a kind. The row of a record is its position.
    All(Interval<Row>),
    /// Pairs of the row that led to a record, and the record.
    Reached(&'a [(Key<Row>, Key<Row>)], &'a Rows<'a>),
    /// The finished rows of an answer, with one list for each record of a
    /// row. The last one is the innermost.
    Joined(&'a [Vec<Key<Row>>]),
}

impl Rows<'_> {
    /// There is no condition around a route that is followed for all starts.
    pub(super) fn none() -> Self {
        Self::All(Interval::first(0))
    }

    pub(super) fn all(&self) -> Interval<Row> {
        match self {
            Self::All(all) => *all,
            Self::Reached(pairs, _) => Interval::first(pairs.len()),
            Self::Joined(records) => Interval::first(records.last().map_or(0, Vec::len)),
        }
    }

    pub(super) fn iter(&self) -> Fibre<'static, Row> {
        self.all().iter()
    }

    /// The record of a row for `depth` zero, the one before it for one, and
    /// so on. The caller knows its kind.
    pub(super) fn record<X>(&self, depth: usize, row: Key<Row>) -> Key<X> {
        let record = match self {
            Self::All(_) => row,
            Self::Reached(pairs, outer) => match (pairs[row.index()], depth) {
                ((_, record), 0) => record,
                ((owner, _), _) => outer.record(depth - 1, owner),
            },
            Self::Joined(records) => records[records.len() - 1 - depth][row.index()],
        };
        Key::at(record.pos())
    }
}
