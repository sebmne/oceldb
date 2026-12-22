//! Breadth-first traversal of a prepared object-to-object path.

use std::collections::VecDeque;

use super::seen::Seen;
use super::{Cursor, Record};
use crate::query::physical::Reach;
use crate::store::{Key, O};

/// Keep one idle search per cursor, including its queue for small frontiers.
/// A suspended outer search keeps its own state during a nested search.
#[derive(Default)]
pub(super) struct SearchCache(Option<Box<Search>>);

impl SearchCache {
    pub(super) fn start(&mut self, base: usize, origin: Key<O>) -> Box<Search> {
        if let Some(mut search) = self.0.take() {
            search.base = base;
            search.origin = origin;
            return search;
        }
        Box::new(Search {
            base,
            origin,
            depth: 0,
            remaining: 0,
            queue: VecDeque::new(),
            visited: Seen::default(),
        })
    }

    pub(super) fn recycle(&mut self, mut search: Box<Search>) {
        // Limit retained queue storage to 16 KiB even after a wide search.
        const MAX_CACHED_KEYS: usize = 4096;
        if search.queue.capacity() > MAX_CACHED_KEYS {
            search.queue = VecDeque::new();
        } else {
            search.queue.clear();
        }
        search.visited = Seen::default();
        search.depth = 0;
        search.remaining = 0;
        self.0 = Some(search);
    }
}

/// The cursor holds the step's suspended fibres above `base`. Only keys
/// are queued. All inputs in a layer produce results at the same depth.
pub(super) struct Search {
    base: usize,
    origin: Key<O>,
    // Depth of the results produced by the current input. Zero before
    // starting. The first `remaining` queued objects are its siblings.
    depth: usize,
    remaining: usize,
    queue: VecDeque<Key<O>>,
    visited: Seen,
}

impl Search {
    fn next_input(&mut self) -> Option<Record> {
        if self.depth == 0 {
            self.depth = 1;
            return Some(Record::Object(self.origin));
        }
        let node = self.queue.pop_front()?;
        if self.remaining == 0 {
            // The queue now holds exactly the rest of the new layer.
            self.remaining = self.queue.len();
            self.depth += 1;
        } else {
            self.remaining -= 1;
        }
        Some(Record::Object(node))
    }

    pub(super) fn next(&mut self, cursor: &mut Cursor<'_>, step: &Reach<'_>) -> Option<Record> {
        let count = cursor.store.objects().len();
        while cursor.next_from(&step.body, self.base, step.input, || self.next_input()) {
            let record = cursor.get(step.end);
            let Record::Object(dest) = record else {
                unreachable!("validated object path")
            };
            let expand = self.depth < step.max_depth && dest != self.origin;
            if let Some(slot) = step.projection {
                // A shorter route can expose new descendants of an object
                // already emitted for this tuple. Deduplicate at enqueue time.
                let state = &mut cursor.projections[slot.0];
                if expand
                    && state
                        .expanded
                        .schedule(dest, self.depth, count, step.max_depth)
                {
                    // Only remember starts that actually grow a frontier.
                    if self.depth == 1 && self.queue.is_empty() {
                        state
                            .expanded
                            .schedule(self.origin, 0, count, step.max_depth);
                    }
                    self.queue.push_back(dest);
                }
                if state.seen.insert(cursor.store, record) {
                    return Some(record);
                }
            } else if self.visited.insert(cursor.store, record) {
                // Without a shared projection, first discovery is shortest.
                if expand {
                    self.queue.push_back(dest);
                }
                return Some(record);
            }
        }
        None
    }
}
