//! Follow a plan with the algebra, and build the result.

mod check;
mod follow;
mod output;
mod read;
mod rows;

pub(super) use output::batch;

use super::path::Row;
use super::plan::{Plan, Route};
use crate::algebra::{Key, Log, Relation};
use rows::Rows;

/// The records of every row of the result, one list for each part.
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
