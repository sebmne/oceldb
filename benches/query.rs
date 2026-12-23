//! End-to-end query benchmarks over deterministic, warm OCEL stores.

#[path = "query/ids.rs"]
mod ids;
#[path = "query/reachability.rs"]
mod reachability;
#[path = "common/synthetic.rs"]
mod synthetic;
#[path = "query/traversal.rs"]
mod traversal;

use std::cell::LazyCell;
use std::time::Duration;

use arrow_array::LargeStringArray;
use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, BenchmarkId, Criterion, criterion_group, criterion_main};
use oceldb::query::{ObjectVar, Traversal};
use oceldb::{OCEL, Query};

fn sizes() -> impl Iterator<Item = usize> {
    let large = std::env::var("OCELDB_BENCH_LARGE").as_deref() == Ok("1");
    [1_000, 10_000, 100_000]
        .into_iter()
        .chain(large.then_some(1_000_000))
}

/// Build and check the traversal once, only if Criterion selects this case.
/// Each timed call plans the query, collects its Arrow result and drops it.
fn collect(
    group: &mut BenchmarkGroup<'_, WallTime>,
    case: &str,
    size: usize,
    fixture: fn(usize) -> OCEL,
    build: impl FnOnce(Traversal<'_, ObjectVar>) -> Traversal<'_, ObjectVar>,
    expected: impl IntoIterator<Item = usize>,
) {
    let ocel = LazyCell::new(|| fixture(size));
    let path = LazyCell::new(|| {
        let path = build(Query::new(&ocel).objects());
        let batch = path.collect().unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap();
        let actual = ids.iter().map(|id| id.unwrap().parse::<usize>().unwrap());
        assert!(
            actual.eq(expected),
            "unexpected object IDs or order in {case}/{size}"
        );
        path
    });
    group.bench_function(BenchmarkId::new(case, size), |b| {
        let path = LazyCell::force(&path);
        b.iter(|| path.collect().unwrap());
    });
}

criterion_group! {
    name = queries;
    config = Criterion::default()
        .sample_size(30)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(2));
    targets = traversal::scan, ids::bench, traversal::bench, reachability::bench
}
criterion_main!(queries);
