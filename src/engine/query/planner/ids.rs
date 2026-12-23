//! Resolve literal IDs once in the namespace of the referenced role.

use crate::engine::key_set::KeySet;
use crate::query::logical::{Role, Scan, Sort};
use crate::query::physical::{BoundPredicate, Decision, Source, Target};
use crate::store::Snapshot;

pub(super) fn bind<'a>(
    store: &Snapshot,
    role: Role,
    sort: Sort,
    names: &[String],
) -> BoundPredicate<'a> {
    let mut keys = KeySet::default();
    for id in names {
        insert(&mut keys, store, sort, id);
    }
    if keys.is_empty() {
        BoundPredicate::Constant(false)
    } else {
        BoundPredicate::IdIn(role, keys)
    }
}

fn insert(keys: &mut KeySet, store: &Snapshot, sort: Sort, id: &str) {
    match sort {
        Sort::Event => {
            if let Some(event) = store.event(id) {
                keys.insert(event.pos(), store.events().len());
            }
        }
        Sort::Object => {
            if let Some(object) = store.object(id) {
                keys.insert(object.pos(), store.objects().len());
            }
        }
        _ => unreachable!("validated ID property"),
    }
}

/// Only a list selected as the scan source needs to be in store order.
pub(super) fn source(store: &Snapshot, scan: Scan, keys: KeySet) -> Source {
    let positions = keys.into_sorted().into_iter();
    match scan {
        Scan::Events(_) => Source::EventKeys(
            positions
                .map(|i| store.events().nth(i as usize).unwrap())
                .collect(),
        ),
        Scan::Objects(_) => Source::ObjectKeys(
            positions
                .map(|i| store.objects().nth(i as usize).unwrap())
                .collect(),
        ),
    }
}

/// A pure OR accepts on every hit and tries the next ID on every miss.
/// Checking both exits excludes conjunctions nested inside the branch.
pub(super) fn is_disjunction(root: Role, tests: &[Decision<'_>]) -> bool {
    tests.len() >= 2
        && tests.iter().enumerate().all(|(i, test)| {
            let miss = if i + 1 == tests.len() {
                Target::Reject
            } else {
                Target::Test(i + 1)
            };
            let same_role = match test.test {
                BoundPredicate::Id(r, _) | BoundPredicate::IdIn(r, _) => r == root,
                // A list containing only unknown IDs folds to false.
                BoundPredicate::Constant(false) => true,
                _ => false,
            };
            same_role && test.expected && test.pass == Target::Accept && test.fail == miss
        })
}

/// Explicit OR chains still qualify for the same scan as an ID list.
pub(super) fn disjunction_source(store: &Snapshot, scan: Scan, tests: Vec<Decision<'_>>) -> Source {
    let (sort, count) = match scan {
        Scan::Events(_) => (Sort::Event, store.events().len()),
        Scan::Objects(_) => (Sort::Object, store.objects().len()),
    };
    let mut keys = KeySet::default();
    for test in tests {
        match test.test {
            BoundPredicate::Id(_, id) => insert(&mut keys, store, sort, id),
            BoundPredicate::IdIn(_, set) if keys.is_empty() => keys = set,
            BoundPredicate::IdIn(_, set) => {
                for position in set.into_sorted() {
                    keys.insert(position, count);
                }
            }
            BoundPredicate::Constant(false) => {}
            _ => unreachable!("validated ID disjunction"),
        }
    }
    source(store, scan, keys)
}
