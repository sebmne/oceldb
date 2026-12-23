//! Bounded searches, full graph exploration and repeated composite paths.

use criterion::{Criterion, Throughput};

use crate::{collect, sizes, synthetic};

pub fn bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("query/reachable");
    // Depth zero never scans the objects. Only elapsed time is meaningful.
    for n in sizes() {
        collect(
            &mut group,
            "isolated_depth_0",
            n,
            synthetic::isolated,
            |objects| objects.reachable(0, |o| o.targets()),
            [],
        );
    }
    for n in sizes() {
        group.throughput(Throughput::Elements(n as u64));

        for depth in [1, 2] {
            collect(
                &mut group,
                &format!("isolated_depth_{depth}"),
                n,
                synthetic::isolated,
                |objects| objects.reachable(depth, |o| o.targets()),
                [],
            );
        }

        collect(
            &mut group,
            "chain",
            n,
            synthetic::chain,
            |objects| objects.with_id("0").reachable(usize::MAX, |o| o.targets()),
            1..n,
        );
        collect(
            &mut group,
            "chain_all_starts",
            n,
            synthetic::chain,
            |objects| objects.reachable(3, |o| o.targets()),
            1..n,
        );

        collect(
            &mut group,
            "cycle",
            n,
            synthetic::cycle,
            |objects| objects.with_id("0").reachable(usize::MAX, |o| o.targets()),
            (1..n).chain([0]),
        );

        collect(
            &mut group,
            "binary_tree",
            n,
            synthetic::binary_tree,
            |objects| objects.with_id("0").reachable(usize::MAX, |o| o.targets()),
            1..n,
        );

        for depth in [1, 2] {
            collect(
                &mut group,
                &format!("star_depth_{depth}"),
                n,
                synthetic::star,
                |objects| objects.with_id("0").reachable(depth, |o| o.targets()),
                1..n,
            );
        }

        collect(
            &mut group,
            "parallel",
            n,
            synthetic::parallel,
            |objects| objects.with_id("0").reachable(1, |o| o.targets().targets()),
            [2],
        );

        collect(
            &mut group,
            "diamond",
            n,
            synthetic::diamond,
            |objects| objects.with_id("0").reachable(2, |o| o.targets()),
            1..=n + 1,
        );
    }
}
