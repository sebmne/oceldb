//! The values of an attribute over time.

use crate::algebra::{FO, H, Key, Log, O, Set, T, Truth};
use crate::engine::path::Row;

/// All values that an attribute ever had, for all objects of a log.
///
/// They have rows of their own, so that a condition on the values does not
/// ask those of other attributes.
pub(crate) struct Values {
    /// Ordered by object.
    assignments: Vec<Key<H>>,
    /// The objects whose type declares the attribute.
    declared: Set<O>,
}

impl Values {
    pub(crate) fn new(log: &Log, field: impl Fn(Key<T>) -> Option<Key<FO>>) -> Self {
        let fields = log.otypes.iter().filter_map(&field);
        let assignments = fields.flat_map(|f| log.object_field.interval(f).iter());
        Self {
            assignments: assignments.collect(),
            declared: log.objects.such_that(|o| field(log.otype(o)).is_some()),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.assignments.len()
    }

    pub(crate) fn get(&self, row: Key<Row>) -> Key<H> {
        self.assignments[row.index()]
    }

    /// The rows of the values of an object.
    pub(crate) fn of(&self, log: &Log, o: Key<O>) -> impl Iterator<Item = Key<Row>> + use<> {
        let object = |h: &Key<H>| log.for_object(*h).pos();
        let start = self.assignments.partition_point(|h| object(h) < o.pos());
        let end = self.assignments.partition_point(|h| object(h) <= o.pos());
        (start as u32..end as u32).map(Key::at)
    }

    pub(crate) fn is_declared(&self, o: Key<O>) -> bool {
        self.declared.contains(o)
    }

    /// The objects for which the test is true for any of their values, which
    /// is the image under `forObject`.
    pub(crate) fn any(&self, log: &Log, test: &Truth<Row>) -> Truth<O> {
        let objects = |rows: &Set<Row>| {
            let objects = rows.iter().map(|row| log.for_object(self.get(row)));
            Set::of(log.objects, objects)
        };
        Truth {
            yes: objects(&test.yes),
            // False needs every value to be false.
            no: !objects(&!test.no.clone()) & &self.declared,
        }
    }
}
