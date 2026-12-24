//! Follow a plan with the algebra.

mod check;
mod follow;
mod read;
mod rows;

use super::path::Row;
use super::plan::{Column, Part, Plan, Route};
use crate::Value;
use crate::algebra::{Key, Log, Relation, Set};
use rows::Rows;

/// The rows that a path leads to. Each one has a record for every part.
pub(crate) struct Answer<'a> {
    pub(crate) parts: Vec<Part<'a>>,
    /// One list for each part.
    records: Vec<Vec<Key<Row>>>,
    log: &'a Log,
}

impl<'a> Answer<'a> {
    pub(super) fn new(plan: Plan<'a>, log: &'a Log) -> Self {
        let records = records(&plan, log);
        let parts = plan.parts;
        Self {
            parts,
            records,
            log,
        }
    }

    /// The record of every row for this part.
    pub(crate) fn records(&self, part: usize) -> &[Key<Row>] {
        &self.records[part]
    }

    /// The value of every row for an attribute that was added to this part.
    pub(crate) fn values(
        &self,
        part: usize,
        column: &Column<'a>,
    ) -> impl Iterator<Item = Option<Value<'a>>> {
        // It can depend on the time of an earlier record.
        let rows = Rows::Joined(&self.records[..=part]);
        let read = move |row| column.value.read(self.log, &rows, row).flatten();
        (0..self.records[part].len() as u32).map(move |row| read(Key::at(row)))
    }
}

/// The records at the end of a path without bound records.
pub(super) fn ends(plan: &Plan<'_>, log: &Log) -> Set<Row> {
    let [route] = &plan.routes[..] else {
        unreachable!("a path in a part of the log binds no records")
    };
    route.ends(log)
}

/// The records of every row, one list for each part.
fn records(plan: &Plan<'_>, log: &Log) -> Vec<Vec<Key<Row>>> {
    let (first, rest) = plan.routes.split_first().expect("a path has a first part");
    let mut records = vec![Vec::new(); plan.parts.len()];
    let ends = first.ends(log);
    for block in Relation::blocks(ends.iter().map(|x| (x, x))) {
        let rows = Rows::Reached(block.as_slice(), &Rows::none());
        join(rest, &rows, log, &mut |rows| {
            for (i, records) in records.iter_mut().enumerate() {
                let depth = rest.len() - i;
                records.extend(rows.iter().map(|row| rows.record::<Row>(depth, row)));
            }
        });
    }
    records
}

/// Continues every row along the routes and calls `emit` with the rows at
/// the end. Only a block of rows for each route is in memory at a time.
fn join(routes: &[Route<'_>], rows: &Rows<'_>, log: &Log, emit: &mut dyn FnMut(&Rows<'_>)) {
    let Some((route, rest)) = routes.split_first() else {
        return emit(rows);
    };
    for ends in route.follow_each(rows, 0, log) {
        let rows = Rows::Reached(ends.as_slice(), rows);
        join(rest, &rows, log, emit);
    }
}
