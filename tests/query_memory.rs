//! Counting needs little memory, even if all events share one object.

#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use oceldb::expr::{Condition, EventVar, Steps, Tested};
use oceldb::{OCEL, Query, Timestamp};

/// Counts the bytes in use and the most there have been.
struct Counting;

static USED: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: the system allocator does all the work.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let used = USED.fetch_add(layout.size(), Relaxed) + layout.size();
        PEAK.fetch_max(used, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        USED.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

type Case = (fn(&Steps<Tested, EventVar>) -> Condition, usize);

#[test]
fn counting_on_a_shared_object_needs_little_memory() {
    const N: usize = 3_000;
    let mut log = OCEL::builder().object("hub", "x");
    for i in 0..N {
        let id = format!("e{i}");
        log = log.event(&id, "a", Timestamp::from_unix_micros(i as i64));
        // Parallel links lead to the same event, which counts once.
        log = log.link(&id, "hub", None).link(&id, "hub", Some("again"));
    }
    let ocel = log.event("alone", "a", Timestamp::from_unix_micros(0));
    let ocel = ocel.build().unwrap();
    let cases: [Case; 6] = [
        (|e| e.objects().events().at_least(2), N),
        (|e| e.objects().events().exactly(1), 0),
        (|e| e.objects().events().with_id("e7").exactly(1), N),
        (|e| e.objects().events().at_most(5), 1),
        (|e| e.objects().events().exactly(N), N),
        (|e| e.objects().events().at_least(N + 1), 0),
    ];
    for (i, (condition, expected)) in cases.into_iter().enumerate() {
        let before = USED.load(Relaxed);
        PEAK.store(before, Relaxed);
        let found = Query::new(&ocel).events().filter(condition).collect();
        assert_eq!(found.unwrap().num_rows(), expected, "case {i}");
        let peak = PEAK.load(Relaxed) - before;
        assert!(peak < 20 << 20, "case {i} needs {peak} bytes");
    }
}
