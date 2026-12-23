//! Adaptive depth table shared by searches over the same retained tuple.

use rapidhash::RapidHashMap;

use crate::store::{Key, O};

/// The shallowest expansion of each object across starts with the same
/// retained roles. Ordinary projections never allocate the table.
#[derive(Default)]
pub(super) struct Expansions(Option<Box<Depths>>);

enum Depths {
    Sparse(RapidHashMap<Key<O>, u32>),
    Bytes(Vec<u8>),
    Wide(Vec<u32>),
}

fn improve<T: Ord>(best: &mut T, depth: T) -> bool {
    if depth >= *best {
        return false;
    }
    *best = depth;
    true
}

impl Expansions {
    /// Returns true if this route leaves more steps for descendants than
    /// any previous route to this object within the same projection.
    pub(super) fn schedule(
        &mut self,
        object: Key<O>,
        depth: usize,
        count: usize,
        limit: usize,
    ) -> bool {
        // A shortest path has at most count - 1 steps. Closing a cycle
        // can take one more step before improve rejects the revisit.
        debug_assert!(depth < limit && depth <= count);
        let table = self
            .0
            .get_or_insert_with(|| Box::new(Depths::Sparse(RapidHashMap::default())));
        let pos = object.pos() as usize;
        let map = match table.as_mut() {
            Depths::Bytes(depths) => return improve(&mut depths[pos], depth as u8),
            Depths::Wide(depths) => return improve(&mut depths[pos], depth as u32),
            Depths::Sparse(map) => map,
        };
        if !improve(map.entry(object).or_insert(u32::MAX), depth as u32) {
            return false;
        }
        // Switch when a dense table costs at most 16 bytes per tracked
        // key. Reserve the largest value in either width for unseen keys.
        let compact = limit <= u8::MAX as usize;
        let threshold = count.div_ceil(if compact { 16 } else { 4 });
        if map.len() >= threshold {
            **table = if compact {
                let mut depths = vec![u8::MAX; count];
                for (key, &d) in map.iter() {
                    depths[key.pos() as usize] = d as u8;
                }
                Depths::Bytes(depths)
            } else {
                let mut depths = vec![u32::MAX; count];
                for (key, &d) in map.iter() {
                    depths[key.pos() as usize] = d;
                }
                Depths::Wide(depths)
            };
        }
        true
    }
}
