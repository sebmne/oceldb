//! What was found from single records already.

use std::cell::{Cell, OnceCell, RefCell};

use rapidhash::RapidHashMap;

use super::cost::SPARSE;
use crate::engine::records::Records;

/// What is known about the records on a route.
pub(in crate::engine) struct Memo {
    /// From this move on, a route does not depend on the records before it.
    pub(super) closed: usize,
    /// For the start of each move what the rest of the route finds.
    pub(super) found: Vec<Found>,
    /// All starts from which the route leads anywhere.
    pub(super) starts: OnceCell<Records>,
}

/// One number for each record that was asked for. It moves from a map to a
/// list once there are many.
#[derive(Default)]
pub(super) struct Found {
    few: RefCell<RapidHashMap<u32, u32>>,
    /// Zero stands for unknown, so all numbers are one higher.
    many: OnceCell<Box<[Cell<u32>]>>,
}

impl Memo {
    pub(in crate::engine) fn new(moves: usize, closed: usize) -> Self {
        let found = (0..moves).map(|_| Found::default()).collect();
        let starts = OnceCell::new();
        Self {
            closed,
            found,
            starts,
        }
    }
}

impl Found {
    #[inline]
    pub(super) fn get(&self, x: u32) -> Option<u32> {
        match self.many.get() {
            Some(many) => many[x as usize].get().checked_sub(1),
            None => self.few.borrow().get(&x).copied(),
        }
    }

    /// `size` is the number of all records of this kind.
    #[inline]
    pub(super) fn set(&self, x: u32, found: u32, size: usize) {
        if let Some(many) = self.many.get() {
            return many[x as usize].set(found + 1);
        }
        let mut few = self.few.borrow_mut();
        few.insert(x, found);
        if few.len() > size / SPARSE {
            let many = vec![Cell::new(0); size].into_boxed_slice();
            few.drain()
                .for_each(|(x, found)| many[x as usize].set(found + 1));
            let _ = self.many.set(many);
        }
    }
}
