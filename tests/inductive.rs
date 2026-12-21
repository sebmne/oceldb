//! The Inductive Miner rediscovers small models from their behaviour.

use std::collections::BTreeSet;

use oceldb::discovery::InductiveMiner;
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
    InductiveMiner::new().mine(&traces(log)).notation()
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
    // `weigh` is divergence, not a loop. It is a resource, and even if it
    // were not, it does not skip `load`: it takes no part in it.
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
    let tree = InductiveMiner::new().mine(&ocel);
    assert_eq!(tree.notation(), "→(load, weigh)");
    let not_resource = InductiveMiner::new().divergence_threshold(2.0);
    assert_eq!(not_resource.mine(&ocel), tree);
    let Kind::Sequence([_, weigh]) = tree.kind() else {
        panic!("{tree:?}");
    };
    let Kind::Leaf(weigh) = weigh.kind() else {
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
        .filter_map(|leaf| leaf.activity().map(str::to_owned))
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
        let ocel = traces(&log);
        let tree = InductiveMiner::new().mine(&ocel);
        let mut found = leaves(&tree);
        found.sort();
        let expected: BTreeSet<_> = log
            .iter()
            .flat_map(|(_, t)| t.iter().map(|a| a.to_string()))
            .collect();
        assert_eq!(
            found,
            expected.into_iter().collect::<Vec<_>>(),
            "{log:?} {tree:?}"
        );
    }
}

/// Ten orders, the first ones with other steps.
fn orders(others: usize, other: &[&str]) -> OCEL {
    let usual = ["place", "pay", "ship"];
    let log: Vec<(String, &[&str])> = (0..10)
        .map(|i| (format!("o{i}"), if i < others { other } else { &usual[..] }))
        .collect();
    let log: Vec<(&str, &[&str])> = log.iter().map(|(o, t)| (o.as_str(), *t)).collect();
    traces(&log)
}

#[test]
fn noise_is_left_out_in_each_part() {
    let mine = |ocel: &OCEL, noise: f64| {
        InductiveMiner::new()
            .noise_threshold(noise)
            .mine(ocel)
            .notation()
    };
    // One order of ten skips pay. Pay is about once: p̂ = 10 / 19 is
    // within 0.2 of ½, but not within 0.01.
    let skip = orders(1, &["place", "ship"]);
    assert_eq!(mine(&skip, 0.0), "→(place, ×(pay, τ), ship)");
    assert_eq!(mine(&skip, 0.01), "→(place, ×(pay, τ), ship)");
    assert_eq!(mine(&skip, 0.2), "→(place, pay, ship)");
    // Seven of ten skip it: p̂ = 10 / 13 is not within 0.2 of ½.
    assert_eq!(
        mine(&orders(7, &["place", "ship"]), 0.2),
        "→(place, ×(pay, τ), ship)"
    );
    // One order pays again after shipping. Nine of ten end after ship, so
    // the edge back to pay is rare next to the end.
    let again = orders(1, &["place", "pay", "ship", "pay"]);
    assert_eq!(mine(&again, 0.0), "→(place, ↺(→(pay, ×(ship, τ)), τ))");
    assert_eq!(mine(&again, 0.2), "→(place, pay, ship)");
}

#[test]
fn only_types_that_take_part_skip_and_choose() {
    // Orders are placed and shipped, boxes packed and shipped. Boxes start
    // at pack, but take no part in place, so place is no choice.
    let t = Timestamp::from_unix_micros;
    let ocel = OCEL::builder()
        .object("o", "order")
        .object("b", "box")
        .event("e1", "place", t(0))
        .event("e2", "pack", t(1))
        .event("e3", "ship", t(2))
        .link("e1", "o", None)
        .link("e2", "b", None)
        .link("e3", "o", None)
        .link("e3", "b", None)
        .build()
        .unwrap();
    // Place and pack share no type, so they are independent, not a choice.
    let tree = InductiveMiner::new().mine(&ocel).notation();
    assert_eq!(tree, "→(∧(pack, place), ship)");
}

#[test]
fn set_resources_replace_the_divergent_ones() {
    let miner = InductiveMiner::new().resources(["truck", "forklift", "truck"]);
    let types: Vec<&str> = miner
        .resource_types()
        .unwrap()
        .iter()
        .map(|t| &**t)
        .collect();
    assert_eq!(types, ["forklift", "truck"]);
    assert_eq!(InductiveMiner::new().resource_types(), None);
    assert_eq!(InductiveMiner::new().divergence(), 0.9);
}

#[test]
fn rare_convergence_is_noise() {
    // One of ten orders is placed with two items.
    let t = Timestamp::from_unix_micros;
    let mut builder = OCEL::builder().object("extra", "item");
    for i in 0..10 {
        let (o, it, e) = (format!("o{i}"), format!("i{i}"), format!("e{i}"));
        builder = builder
            .object(&o, "order")
            .object(&it, "item")
            .event(&e, "place", t(i))
            .link(&e, &o, None)
            .link(&e, &it, None);
        if i == 0 {
            builder = builder.link(&e, "extra", None);
        }
    }
    let ocel = builder.build().unwrap();
    let arc = |noise: f64| {
        let tree = InductiveMiner::new().noise_threshold(noise).mine(&ocel);
        tree.leaves()
            .next()
            .and_then(|leaf| leaf.arc("item"))
            .unwrap()
    };
    assert!(arc(0.0).is_variable());
    assert!(arc(0.05).is_variable());
    assert!(!arc(0.2).is_variable());
    assert!(!arc(0.2).is_optional());
}

#[test]
fn only_the_types_that_skip_take_the_tau() {
    // Boxes are packed and shipped, one order of two is paid.
    let t = Timestamp::from_unix_micros;
    let ocel = OCEL::builder()
        .object("o1", "order")
        .object("o2", "order")
        .object("b", "box")
        .event("e1", "pay", t(0))
        .event("e2", "ship", t(1))
        .event("e3", "ship", t(2))
        .link("e1", "o1", None)
        .link("e2", "o1", None)
        .link("e2", "b", None)
        .link("e3", "o2", None)
        .build()
        .unwrap();
    let tree = InductiveMiner::new().mine(&ocel);
    assert_eq!(tree.notation(), "→(×(pay, τ), ship)");
    let tau = tree.leaves().find(|leaf| leaf.is_silent()).unwrap();
    let types: Vec<_> = tau.types().map(|(otype, _)| otype).collect();
    assert_eq!(types, ["order"]);
}
