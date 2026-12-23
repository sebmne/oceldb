//! ID scans, direct object relations and qualified event-mediated navigation.

use criterion::{Criterion, Throughput};

use crate::{collect, sizes, synthetic};

pub fn scan(c: &mut Criterion) {
    const COUNT: usize = 1_000;
    let mut group = c.benchmark_group("query/scan");
    group.throughput(Throughput::Elements(COUNT as u64));
    for n in sizes() {
        let positions = (0..COUNT).map(|i| i * n / COUNT);
        let requested = positions.clone().rev().map(|i| i.to_string());
        collect(
            &mut group,
            "with_ids",
            n,
            synthetic::isolated,
            |objects| objects.with_ids(requested),
            positions,
        );
    }
}

pub fn bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("query/traversal");
    for n in sizes() {
        group.throughput(Throughput::Elements(n as u64));

        collect(
            &mut group,
            "isolated",
            n,
            synthetic::isolated,
            |objects| objects.targets(),
            [],
        );

        collect(
            &mut group,
            "star",
            n,
            synthetic::star,
            |objects| objects.with_id("0").targets(),
            1..n,
        );

        collect(
            &mut group,
            "parallel",
            n,
            synthetic::parallel,
            |objects| objects.with_id("0").targets().targets(),
            [2],
        );

        collect(
            &mut group,
            "diamond",
            n,
            synthetic::diamond,
            |objects| objects.with_id("0").targets().targets(),
            [n + 1],
        );

        collect(
            &mut group,
            "mail",
            n,
            synthetic::mail,
            |objects| objects.with_id("0").events_via("FROM").objects_via("TO"),
            1..=n,
        );
    }
}
