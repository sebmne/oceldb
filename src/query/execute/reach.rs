//! Breadth-first traversal of a prepared object-to-object path.

use std::collections::VecDeque;

use rapidhash::RapidHashMap;

use super::seen::Seen;
use super::{Cursor, Record};
use crate::query::physical::Reach;
use crate::store::{Key, O};

/// The shallowest expansion of each object across starts with the same
/// retained roles. Ordinary projections never allocate the map.
#[derive(Default)]
pub(super) struct Expansions(Option<Box<RapidHashMap<Key<O>, usize>>>);

impl Expansions {
    fn improve(&mut self, object: Key<O>, depth: usize) -> bool {
        let depths = self.0.get_or_insert_with(Default::default);
        let best = depths.entry(object).or_insert(usize::MAX);
        if depth >= *best {
            return false;
        }
        *best = depth;
        true
    }
}

/// One search per starting object. The cursor holds the step's suspended
/// fibres above `base`, so a single match can satisfy an existence test.
pub(super) struct Search {
    base: usize,
    origin: Key<O>,
    depth: usize,
    queue: VecDeque<(Key<O>, usize)>,
    visited: Seen,
}

impl Search {
    pub(super) fn new(base: usize, origin: Key<O>) -> Self {
        Self {
            base,
            origin,
            depth: 0,
            queue: VecDeque::from([(origin, 0)]),
            // A positive-length cycle can still yield the origin once.
            visited: Seen::default(),
        }
    }

    fn next_input(&mut self, cursor: &mut Cursor<'_>, step: &Reach<'_>) -> Option<Record> {
        while let Some((node, depth)) = self.queue.pop_front() {
            // A shorter route leaves more steps for unseen descendants.
            // Only a projection shared by several starts needs this check.
            if let Some(slot) = step.projection
                && step.max_depth > 1
                && !cursor.projections[slot.0].expanded.improve(node, depth)
            {
                continue;
            }
            self.depth = depth;
            return Some(Record::Object(node));
        }
        None
    }

    pub(super) fn next(&mut self, cursor: &mut Cursor<'_>, step: &Reach<'_>) -> Option<Record> {
        while cursor.next_from(&step.body, self.base, step.input, |cursor| {
            self.next_input(cursor, step)
        }) {
            let record = cursor.get(step.end);
            if !self.visited.insert(cursor.store, record) {
                continue;
            }
            let Record::Object(dest) = record else {
                unreachable!("validated object path")
            };
            // Enqueue before projecting. An earlier start may have emitted
            // this object without enough depth left to explore it.
            if self.depth + 1 < step.max_depth && dest != self.origin {
                self.queue.push_back((dest, self.depth + 1));
            }
            if let Some(slot) = step.projection
                && !cursor.projections[slot.0].seen.insert(cursor.store, record)
            {
                continue;
            }
            return Some(record);
        }
        None
    }
}
