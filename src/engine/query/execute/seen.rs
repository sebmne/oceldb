//! Deduplicate records of one sort within a projection or relative path.

use super::Record;
use crate::engine::key_set::KeySet;
use crate::store::Snapshot;

/// Each projection has its own set. Edge identity is the occurrence key,
/// so parallel links and relations remain distinct.
#[derive(Default)]
pub(super) struct Seen(KeySet);

impl Seen {
    #[inline]
    pub(super) fn insert(&mut self, store: &Snapshot, record: Record) -> bool {
        let (position, count) = match record {
            Record::Event(e) => (e.pos(), store.events().len()),
            Record::Object(o) => (o.pos(), store.objects().len()),
            Record::Link(l, ..) => (l.pos(), store.link_count()),
            Record::Relation(r, ..) => (r.pos(), store.relation_count()),
        };
        self.0.insert(position, count)
    }
}
