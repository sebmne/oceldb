//! Evaluate a bound predicate against the current row of the cursor.

use super::seen::Seen;
use super::{Cursor, Record};
use crate::query::logical::Role;
use crate::query::logical::expr::Cardinality;
use crate::query::physical::{BoundPredicate, Decision, Instruction, Target};
use crate::store::{Key, Q};

/// A compound filter only needs to decide whether the row survives.
/// All jumps are forward and stay within this filter.
pub(super) fn matches(decisions: &[Decision<'_>], cursor: &mut Cursor<'_>) -> bool {
    let mut next = Target::Test(0);
    loop {
        match next {
            Target::Accept => return true,
            Target::Reject => return false,
            Target::Test(i) => {
                let step = &decisions[i];
                next = if step.test.evaluate(cursor) == Some(step.expected) {
                    step.pass
                } else {
                    step.fail
                };
            }
        }
    }
}

impl BoundPredicate<'_> {
    /// SQL truth values. A comparison involving an absent value is
    /// unknown, even when negated. Only true survives a filter.
    pub(super) fn evaluate(&self, cursor: &mut Cursor<'_>) -> Option<bool> {
        let store = cursor.store;
        Some(match self {
            Self::Constant(value) => *value,
            Self::Activity(role, activity) => {
                let Record::Event(e) = cursor.get(*role) else {
                    unreachable!()
                };
                store.activity_of(e) == *activity
            }
            Self::OType(role, otype) => {
                let Record::Object(o) = cursor.get(*role) else {
                    unreachable!()
                };
                store.otype_of(o) == *otype
            }
            Self::Id(role, id) => match cursor.get(*role) {
                Record::Event(e) => store.event_id(e) == *id,
                Record::Object(o) => store.object_id(o) == *id,
                _ => unreachable!("validated ID property"),
            },
            Self::IdIn(role, keys) => match cursor.get(*role) {
                Record::Event(e) => keys.contains(e.pos()),
                Record::Object(o) => keys.contains(o.pos()),
                _ => unreachable!("validated ID property"),
            },
            Self::Qualifier(role, key) => Some(cursor.qualifier(*role)?) == *key,
            Self::Missing(role) => cursor.qualifier(*role).is_none(),
            Self::IsNull(attr) => cursor.attribute(attr)?.is_none(),
            Self::Compare(a, op, b) => op.test(cursor.read(a)?, cursor.read(b)?),
            Self::EdgeCount(role, test) => cursor.get(*role).matches_edges(store, *test),
            Self::Exists { path, expected } => cursor.walk(path, |_| true) == *expected,
            Self::Count { path, bounds } => cursor.count_matches(path, *bounds, |_| true),
            Self::CountDistinct { path, key, bounds } => {
                let mut seen = Seen::default();
                cursor.count_matches(path, *bounds, |row| seen.insert(store, row.get(*key)))
            }
        })
    }
}

impl Cursor<'_> {
    fn count_matches(
        &mut self,
        path: &[Instruction<'_>],
        bounds: Cardinality,
        mut include: impl FnMut(&Self) -> bool,
    ) -> bool {
        let mut count = 0;
        let limit = bounds.limit();
        self.walk(path, |row| {
            if include(row) {
                count += 1;
            }
            count == limit
        });
        bounds.accepts(count)
    }

    fn qualifier(&self, role: Role) -> Option<Key<Q>> {
        match self.get(role) {
            Record::Link(l, ..) => self.store.link_qualifier_key(l),
            Record::Relation(r, ..) => self.store.relation_qualifier_key(r),
            _ => unreachable!("validated qualifier property"),
        }
    }
}
