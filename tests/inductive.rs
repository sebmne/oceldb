//! The Inductive Miner rediscovers small models from their behaviour.

use std::collections::BTreeSet;

use oceldb::discovery::{DirectlyFollowsMiner, InductiveMiner};
use oceldb::models::{Kind, ProcessTree};
use oceldb::{OCEL, Timestamp};

/// A log where each object runs through its trace, one after the other.
/// The first letter of an object is its type.
fn traces(traces: &[(&str, &[&str])]) -> OCEL {
    let mut builder = OCEL::builder();
    let mut i = 0;
    for (object, _) in traces {
        builder = builder.object(object, &object[..1]);
    }
    for (object, activities) in traces {
        for activity in *activities {
            let id = format!("e{i}");
            builder = builder
                .event(&id, activity, Timestamp::from_unix_micros(i))
                .link(&id, object, None);
            i += 1;
        }
    }
    builder.build().unwrap()
}

fn mine(log: &[(&str, &[&str])]) -> String {
    InductiveMiner::new()
        .mine(&DirectlyFollowsMiner::new().mine(&traces(log)))
        .notation()
}

#[test]
fn sequences_choices_and_skips() {
    assert_eq!(mine(&[("o1", &["a", "b", "c"])]), "→(a, b, c)");
    assert_eq!(
        mine(&[("o1", &["a", "b"]), ("o2", &["a", "c"])]),
        "→(a, ×(b, c))"
    );
    assert_eq!(
        mine(&[("o1", &["a", "b", "c"]), ("o2", &["a", "c"])]),
        "→(a, ×(b, τ), c)"
    );
    // Objects that start late or end early skip the parts before or after.
    assert_eq!(
        mine(&[("o1", &["a", "b"]), ("o2", &["b"])]),
        "→(×(a, τ), b)"
    );
    assert_eq!(
        mine(&[("o1", &["a", "b"]), ("o2", &["a"])]),
        "→(a, ×(b, τ))"
    );
    // Two activities that are skipped together become one choice.
    let skip = [("o1", &["a", "b", "c", "d"] as &[_]), ("o2", &["a", "d"])];
    assert_eq!(mine(&skip), "→(a, ×(τ, →(b, c)), d)");
}

#[test]
fn concurrency_and_loops() {
    let both = [
        ("o1", &["a", "b", "c", "d"] as &[_]),
        ("o2", &["a", "c", "b", "d"]),
    ];
    assert_eq!(mine(&both), "→(a, ∧(b, c), d)");
    let again = [
        ("o1", &["a", "b", "c"] as &[_]),
        ("o2", &["a", "b", "d", "b", "c"]),
    ];
    assert_eq!(mine(&again), "→(a, ↺(b, d), c)");
    assert_eq!(mine(&[("o1", &["a", "a"]), ("o2", &["a"])]), "↺(a, τ)");
    // A loop whose body follows itself directly may skip its redo part.
    let direct = [
        ("o1", &["b", "b"] as &[_]),
        ("o2", &["b", "d", "b"]),
        ("o3", &["b"]),
    ];
    assert_eq!(mine(&direct), "↺(b, ×(d, τ))");
}

#[test]
fn tangled_behaviour_and_repetition() {
    let tangled = [
        ("o1", &["a", "b", "c"] as &[_]),
        ("o2", &["b", "a", "c", "a"]),
        ("o3", &["c", "b"]),
    ];
    // Every pair follows each other both ways, and each starts and ends.
    assert_eq!(mine(&tangled), "∧(a, b, c)");
    // Repeating a whole sequence is a loop with a silent redo part.
    assert_eq!(mine(&[("o1", &["a", "b", "a", "b"])]), "↺(→(a, b), τ)");
    assert_eq!(mine(&[]), "τ");
}

#[test]
fn types_are_mined_together_without_divergence() {
    // A forklift weighs one box after the other. Its edge from `weigh` to
    // `weigh` is divergence, not a loop. It starts at `weigh`, so `load`
    // may be skipped.
    let t = Timestamp::from_unix_micros;
    let ocel = OCEL::builder()
        .object("f1", "forklift")
        .object("b1", "box")
        .object("b2", "box")
        .event("e1", "load", t(0))
        .event("e2", "weigh", t(1))
        .event("e3", "load", t(2))
        .event("e4", "weigh", t(3))
        .link("e1", "b1", None)
        .link("e2", "b1", None)
        .link("e2", "f1", None)
        .link("e3", "b2", None)
        .link("e4", "b2", None)
        .link("e4", "f1", None)
        .build()
        .unwrap();
    let dfg = DirectlyFollowsMiner::new().mine(&ocel);
    let tree = InductiveMiner::new().mine(&dfg);
    assert_eq!(tree.notation(), "→(×(load, τ), weigh)");
    assert_eq!(InductiveMiner::new().mine(&dfg.without_divergence()), tree);
    let Kind::Sequence([_, weigh]) = tree.kind() else {
        panic!("{tree:?}");
    };
    let Kind::Activity(weigh) = weigh.kind() else {
        panic!("{tree:?}");
    };
    let types: Vec<_> = weigh
        .types()
        .map(|(otype, of)| (otype, of.is_divergent()))
        .collect();
    assert_eq!(types, [("box", false), ("forklift", true)]);
}

fn leaves(tree: &ProcessTree) -> Vec<String> {
    tree.leaves()
        .map(|leaf| leaf.activity().to_owned())
        .collect()
}

#[test]
fn random_logs_keep_every_activity_once() {
    let mut state = 11_u64;
    let mut random = |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % n
    };
    let names = ["a", "b", "c", "d", "e", "f"];
    let objects = ["o1", "o2", "o3", "p1", "p2"];
    for _ in 0..300 {
        let log: Vec<(&str, Vec<&str>)> = objects
            .iter()
            .take(1 + random(5) as usize)
            .map(|object| {
                let length = 1 + random(6) as usize;
                (
                    *object,
                    (0..length).map(|_| names[random(6) as usize]).collect(),
                )
            })
            .collect();
        let log: Vec<(&str, &[&str])> = log.iter().map(|(o, t)| (*o, t.as_slice())).collect();
        let dfg = DirectlyFollowsMiner::new().mine(&traces(&log));
        for graph in [dfg.without_rare_edges(0.5), dfg] {
            let tree = InductiveMiner::new().mine(&graph);
            let mut found = leaves(&tree);
            found.sort();
            let expected: BTreeSet<_> = graph.pairs().map(|p| p.activity().to_owned()).collect();
            assert_eq!(
                found,
                expected.into_iter().collect::<Vec<_>>(),
                "{log:?} {tree:?}"
            );
        }
    }
}
