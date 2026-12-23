//! Stream one key per match, in the same order as the Arrow rows.
//! A retained prefix can yield the same final key in several matches.

use super::{Cursor, ExecutionPlan, Record};
use crate::store::{E, Key, O};

pub(in crate::engine::query) fn event_keys(
    plan: ExecutionPlan<'_>,
) -> impl Iterator<Item = Key<E>> + Send {
    records(plan).map(|record| {
        let Record::Event(event) = record else {
            unreachable!("validated event traversal")
        };
        event
    })
}

pub(in crate::engine::query) fn object_keys(
    plan: ExecutionPlan<'_>,
) -> impl Iterator<Item = Key<O>> + Send {
    records(plan).map(|record| {
        let Record::Object(object) = record else {
            unreachable!("validated object traversal")
        };
        object
    })
}

fn records(plan: ExecutionPlan<'_>) -> impl Iterator<Item = Record> + Send {
    let mut roots = plan.scan.open(plan.store);
    let mut cursor = (!plan.program.is_empty()).then(|| Cursor::new(&plan));
    std::iter::from_fn(move || {
        let Some(cursor) = &mut cursor else {
            return roots.next();
        };
        cursor
            .next_match(&plan, roots.as_mut())
            .then(|| cursor.get(plan.result))
    })
    .fuse()
}
