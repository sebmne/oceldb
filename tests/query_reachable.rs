//! `reachable` on every directed graph with three objects.
//!
//! One log holds all 512 graphs side by side, so that a single query runs
//! on all of them. The third object of each graph has a type of its own.

use std::collections::BTreeSet;

use oceldb::expr::{ObjectVar, Steps};
use oceldb::query::Log;
use oceldb::{OCEL, PlanError, Query, QueryError};

const GRAPHS: u32 = 1 << 9;

fn edge(graph: u32, from: u32, to: u32) -> bool {
    graph >> (3 * from + to) & 1 == 1
}

fn name(graph: u32, node: u32) -> String {
    format!("{graph}-{node}")
}

fn log() -> OCEL {
    let mut log = OCEL::builder();
    for graph in 0..GRAPHS {
        for node in 0..3 {
            let otype = if node == 2 { "closed" } else { "open" };
            log = log.object(&name(graph, node), otype);
        }
        for (from, to) in (0..9).map(|i| (i / 3, i % 3)) {
            if edge(graph, from, to) {
                log = log.relation(&name(graph, from), &name(graph, to), None);
            }
        }
    }
    log.build().unwrap()
}

/// The nodes that 1 to `depth` edges lead to. Only nodes below `limit` may
/// be entered.
fn walk(graph: u32, start: u32, depth: usize, limit: u32) -> BTreeSet<u32> {
    let mut all = BTreeSet::new();
    let mut ends = BTreeSet::from([start]);
    for _ in 0..depth {
        let next = |&from: &u32| (0..limit).filter(move |&to| edge(graph, from, to));
        ends = ends.iter().flat_map(next).collect();
        all.extend(&ends);
    }
    all
}

/// The IDs of the nodes that pass the test in each graph.
fn nodes(test: impl Fn(u32, u32) -> bool) -> BTreeSet<String> {
    let all = (0..GRAPHS).flat_map(|graph| (0..3).map(move |node| (graph, node)));
    all.filter(|&(graph, node)| test(graph, node))
        .map(|(graph, node)| name(graph, node))
        .collect()
}

fn ids(objects: Steps<Log<'_>, ObjectVar>) -> BTreeSet<String> {
    use arrow_array::cast::AsArray;
    let batch = objects.collect().unwrap();
    let ids = batch.column(0).as_string::<i64>();
    ids.iter().map(|id| id.unwrap().to_owned()).collect()
}

#[test]
fn every_small_graph_forwards_and_backwards() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    for depth in 0..5 {
        for node in 0..3 {
            let these = nodes(|_, n| n == node);
            let start = objects.with_ids(these.clone());

            let found = ids(start.reachable(depth, |o| o.targets()));
            let expected = nodes(|g, n| walk(g, node, depth, 3).contains(&n));
            assert_eq!(found, expected, "from {node} in {depth} steps");

            // The filter in the step applies to every object on the way.
            let found = ids(start.reachable(depth, |o| o.targets().with_otype("open")));
            let expected = nodes(|g, n| walk(g, node, depth, 2).contains(&n));
            assert_eq!(found, expected, "from {node} in {depth} open steps");

            let leads = objects.with(|o| {
                let open = o.reachable(depth, |o| o.targets().with_otype("open"));
                open.with_ids(these.clone())
            });
            let expected = nodes(|g, n| walk(g, n, depth, 2).contains(&node));
            assert_eq!(ids(leads), expected, "to {node} in {depth} open steps");
        }
    }
}

#[test]
fn every_start_counts_its_own_objects() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    for depth in [0, 1, 2, 3, usize::MAX] {
        for number in 0..=3 {
            let found = objects.filter(|o| o.reachable(depth, |o| o.targets()).exactly(number));
            // Three steps lead to everything that can be reached.
            let expected = nodes(|g, n| walk(g, n, depth.min(3), 3).len() == number);
            assert_eq!(ids(found), expected, "{number} in {depth} steps");
        }
    }
}

#[test]
fn a_repeated_step_can_repeat_and_ends_on_cycles() {
    let ocel = log();
    let start = Query::new(&ocel).objects().with_ids(nodes(|_, n| n == 0));

    let nested = start.reachable(3, |o| o.reachable(2, |o| o.targets()));
    assert_eq!(ids(nested), ids(start.reachable(6, |o| o.targets())));
    let unlimited = start.reachable(usize::MAX, |o| o.targets());
    assert_eq!(ids(unlimited), ids(start.reachable(3, |o| o.targets())));
}

#[test]
fn long_routes_end_at_the_requested_depth() {
    const LENGTH: usize = 300;
    let mut log = OCEL::builder().object("0", "part");
    for i in 1..=LENGTH {
        let (from, to) = ((i - 1).to_string(), i.to_string());
        log = log.object(&to, "part").relation(&from, &to, None);
    }
    let ocel = log.build().unwrap();
    let objects = Query::new(&ocel).objects();
    for depth in [1, 63, 64, 65, 255, 256, 257, LENGTH, usize::MAX] {
        let end = depth.min(LENGTH);
        let found = objects.with_id("0").reachable(depth, |o| o.targets());
        let expected = (1..=end).map(|i| i.to_string()).collect();
        assert_eq!(ids(found), expected, "in {depth} steps");

        // The last start that still counts `end` objects ahead of it.
        let counted = objects.filter(|o| o.reachable(depth, |o| o.targets()).exactly(end));
        let expected = (0..=LENGTH - end).map(|i| i.to_string()).collect();
        assert_eq!(ids(counted), expected, "counted in {depth} steps");
    }
}

#[test]
fn invalid_steps_are_errors_at_any_depth() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    for depth in [0, 1, 5] {
        let nothing = objects.with_id("unknown");
        let typo = nothing.reachable(depth, |o| o.targets().with_otype("typo"));
        assert!(matches!(
            typo.collect(),
            Err(QueryError::Plan(PlanError::UnknownOType(_)))
        ));
    }

    let mut escaped = None;
    let _ = objects.reachable(1, |o| {
        escaped = Some(o.targets());
        o.targets()
    });
    let other = objects.reachable(1, |_| escaped.unwrap());
    assert!(matches!(
        other.collect(),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));
}
