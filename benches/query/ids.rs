//! Vary the number of literal IDs while keeping the graph fixed.

use criterion::{Criterion, Throughput};

use crate::{collect, synthetic};

const N: usize = 50_000;

pub fn bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("query/ids");
    for k in [2, 32, 128] {
        // The last k objects are deliberately listed in reverse scan order.
        let ids = || (N - k..N).rev().map(|i| i.to_string());
        group.throughput(Throughput::Elements(N as u64));
        collect(
            &mut group,
            "traversal",
            k,
            |_| synthetic::chain(N),
            |objects| objects.targets().with_ids(ids()),
            N - k..N,
        );
        collect(
            &mut group,
            "relative",
            k,
            |_| synthetic::chain(N),
            |objects| objects.with(|o| o.targets().with_ids(ids())),
            N - k - 1..N - 1,
        );
        collect(
            &mut group,
            "negation",
            k,
            |_| synthetic::isolated(N),
            |objects| objects.filter(|o| !o.id().is_in(ids())),
            0..N - k,
        );
        group.throughput(Throughput::Elements((N - k) as u64));
        collect(
            &mut group,
            "reachable",
            k,
            |_| synthetic::chain(N),
            |objects| {
                objects.with_id("0").reachable(usize::MAX, |o| {
                    o.targets().filter(|target| !target.id().is_in(ids()))
                })
            },
            1..N - k,
        );
    }
}
