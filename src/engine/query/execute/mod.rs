//! Execute a prepared traversal as Arrow batches or internal record keys.

mod batch;
mod cursor;
mod expansions;
mod keys;
mod operand;
mod predicate;
mod reach;
mod scan;
mod seen;

use batch::Batch;
use cursor::Cursor;
pub(super) use keys::{event_keys, object_keys};

use super::physical::ExecutionPlan;
use super::{QueryError, RecordBatch};
use crate::store::{E, Key, L, O, R};

/// One binding. The walks already supply both endpoints in recorded order.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Record {
    Event(Key<E>),
    Object(Key<O>),
    Link(Key<L>, Key<E>, Key<O>),
    Relation(Key<R>, Key<O>, Key<O>),
}

pub(super) fn collect(plan: &ExecutionPlan<'_>) -> Result<RecordBatch, QueryError> {
    let store = plan.store;
    let mut batch = Batch::new(&plan.outputs, plan.occurrence_ids);
    let roots = plan.scan.open(store);
    if plan.program.is_empty() {
        for record in roots {
            batch.push_root(store, record);
        }
    } else {
        let mut cursor = Cursor::new(plan);
        for record in roots {
            cursor.set(plan.scan.role, record);
            cursor.walk(&plan.program, |cursor| {
                batch.push(cursor);
                false
            });
        }
    }
    batch.finish().map_err(QueryError::Arrow)
}

pub(super) fn batches(
    plan: ExecutionPlan<'_>,
) -> impl Iterator<Item = Result<RecordBatch, QueryError>> {
    const BATCH_ROWS: usize = 4_096;

    let store = plan.store;
    let mut roots = plan.scan.open(store);
    // Keep open fibres and projection sets across batch boundaries.
    let mut cursor = (!plan.program.is_empty()).then(|| Cursor::new(&plan));
    let mut failed = false;

    std::iter::from_fn(move || {
        if failed {
            return None;
        }
        // Check for a match before allocating any Arrow buffers.
        let batch = if let Some(cursor) = &mut cursor {
            if !cursor.next_match(&plan, roots.as_mut()) {
                return None;
            }
            let mut batch = Batch::new(&plan.outputs, plan.occurrence_ids);
            batch.push(cursor);
            for _ in 1..BATCH_ROWS {
                if !cursor.next_match(&plan, roots.as_mut()) {
                    break;
                }
                batch.push(cursor);
            }
            batch
        } else {
            let first = roots.next()?;
            let mut batch = Batch::new(&plan.outputs, plan.occurrence_ids);
            batch.push_root(store, first);
            for record in roots.by_ref().take(BATCH_ROWS - 1) {
                batch.push_root(store, record);
            }
            batch
        };
        let result = batch.finish().map_err(QueryError::Arrow);
        failed = result.is_err();
        Some(result)
    })
    .fuse()
}
