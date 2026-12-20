//! The directly-follows graph.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use oceldb::discovery::DirectlyFollowsMiner;
use oceldb::models::DFG;
use oceldb::{OCEL, Timestamp};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

/// Events at 0, 10, 20, … with their activity and objects. The first letter
/// of an object is its type.
fn log(events: &[(&str, &[&str])]) -> OCEL {
    let mut builder = OCEL::builder();
    let objects: BTreeSet<_> = events.iter().flat_map(|(_, objects)| *objects).collect();
    for object in objects {
        builder = builder.object(object, &object[..1]);
    }
    for (i, (activity, objects)) in events.iter().enumerate() {
        let id = format!("e{i}");
        builder = builder.event(&id, activity, t(10 * i as i64));
        for object in *objects {
            builder = builder.link(&id, object, None);
        }
    }
    builder.build().unwrap()
}

fn edges(dfg: &DFG) -> Vec<(&str, &str, &str, u64)> {
    dfg.edges()
        .map(|e| {
            let (source, target) = (e.source(), e.target());
            (e.otype(), source, target, e.count())
        })
        .collect()
}

/// Type and activity with the related, convergent, deficient and divergent
/// events.
fn pairs(dfg: &DFG) -> Vec<(&str, &str, [u64; 4])> {
    dfg.pairs()
        .map(|p| {
            let counts = [
                p.involvement().related_events(),
                p.involvement().convergent_events(),
                p.involvement().deficient_events(),
                p.involvement().divergent_events(),
            ];
            (p.otype(), p.activity(), counts)
        })
        .collect()
}

#[test]
fn every_object_type_has_its_own_edges() {
    let ocel = log(&[
        ("place", &["o1", "i1", "i2"]),
        ("pick", &["i1"]),
        ("pick", &["i2"]),
        ("ship", &["o1", "i1", "i2"]),
    ]);
    let dfg = DirectlyFollowsMiner::new().mine(&ocel);
    let expected = [
        ("i", "place", "pick", 2),
        ("i", "pick", "ship", 2),
        ("o", "place", "ship", 1),
    ];
    assert_eq!(edges(&dfg), expected);
    let pick = dfg.edges().next().unwrap();
    assert_eq!(pick.min_duration(), Duration::from_micros(10));
    assert_eq!(pick.mean_duration(), Duration::from_micros(15));
    assert_eq!(pick.max_duration(), Duration::from_micros(20));

    let place = dfg.pairs().next().unwrap();
    assert_eq!((place.otype(), place.activity()), ("i", "place"));
    assert_eq!(
        (
            place.involvement().participations(),
            place.involvement().related_events()
        ),
        (2, 1)
    );
    assert_eq!((place.starts(), place.ends()), (2, 0));
}

#[test]
fn several_links_to_one_event_are_one_participation() {
    let ocel = log(&[("a", &["o1", "o1"]), ("b", &["o1", "o1", "o1"])]);
    let dfg = DirectlyFollowsMiner::new().mine(&ocel);
    assert_eq!(edges(&dfg), [("o", "a", "b", 1)]);
    let expected = [("o", "a", [1, 0, 0, 0]), ("o", "b", [1, 0, 0, 0])];
    assert_eq!(pairs(&dfg), expected);
}

#[test]
fn events_at_the_same_time_keep_the_order_of_the_log() {
    let ocel = OCEL::builder()
        .object("o1", "order")
        .event("e2", "b", t(0))
        .event("e1", "a", t(0))
        .link("e1", "o1", None)
        .link("e2", "o1", None)
        .build()
        .unwrap();
    let dfg = DirectlyFollowsMiner::new().mine(&ocel);
    assert_eq!(edges(&dfg), [("order", "b", "a", 1)]);
    assert_eq!(dfg.edges().next().unwrap().max_duration(), Duration::ZERO);
    assert!(dfg.to_string().contains("┆ 0s "), "{dfg}");
}

#[test]
fn divergence_counts_the_exceptions() {
    // A forklift weighs containers, twice the first one.
    let ocel = log(&[
        ("weigh", &["f1", "c1"]),
        ("weigh", &["f1", "c1"]),
        ("weigh", &["f1", "c2"]),
        ("weigh", &["f1"]),
        ("load", &["f1", "c1"]),
    ]);
    let dfg = DirectlyFollowsMiner::new().mine(&ocel);
    let expected = [
        ("c", "weigh", [3, 0, 1, 0]),
        ("c", "load", [1, 0, 0, 0]),
        ("f", "weigh", [4, 0, 0, 2]),
        ("f", "load", [1, 0, 0, 0]),
    ];
    assert_eq!(pairs(&dfg), expected);

    let without = dfg.without_divergence();
    let expected = [
        ("c", "weigh", "weigh", 1),
        ("c", "weigh", "load", 1),
        // Only one end is divergent.
        ("f", "weigh", "load", 1),
    ];
    assert_eq!(edges(&without), expected);
    assert_eq!(pairs(&without), pairs(&dfg));
    assert_eq!(edges(&dfg).len(), 4, "the graph itself is unchanged");
}

#[test]
fn other_sets_of_the_type_do_not_diverge() {
    let ocel = log(&[("a", &["d1", "p1"]), ("a", &["d1", "d2", "p2"])]);
    let expected = [("d", "a", [2, 1, 0, 0]), ("p", "a", [2, 0, 0, 0])];
    assert_eq!(pairs(&DirectlyFollowsMiner::new().mine(&ocel)), expected);
}

#[test]
fn logs_without_steps_have_no_edges() {
    let empty = OCEL::builder().build().unwrap();
    let dfg = DirectlyFollowsMiner::new().mine(&empty);
    assert_eq!((dfg.edges().len(), dfg.pairs().len()), (0, 0));

    let ocel = OCEL::builder()
        .object("o1", "order")
        .event("e1", "idle", t(0))
        .build()
        .unwrap();
    let dfg = DirectlyFollowsMiner::new().mine(&ocel);
    assert_eq!((dfg.edges().len(), dfg.pairs().len()), (0, 0));
}

#[test]
fn the_longest_possible_steps_do_not_overflow() {
    let mut builder = OCEL::builder()
        .event("e1", "a", t(i64::MIN))
        .event("e2", "b", t(i64::MAX));
    for object in ["o1", "o2", "o3"] {
        builder = builder.object(object, "order");
        builder = builder.link("e1", object, None).link("e2", object, None);
    }
    let dfg = DirectlyFollowsMiner::new().mine(&builder.build().unwrap());
    let edge = dfg.edges().next().unwrap();
    assert_eq!(edge.count(), 3);
    assert_eq!(edge.mean_duration(), Duration::from_micros(u64::MAX));
    assert_eq!(edge.max_duration(), edge.mean_duration());
}

#[test]
fn rare_edges_are_relative_to_their_source_and_type() {
    let mut events: Vec<(&str, &[&str])> = Vec::new();
    // Ten orders go from a to b, two from a to c, and one from c to b.
    let orders = ["o0", "o1", "o2", "o3", "o4", "o5", "o6", "o7", "o8", "o9"];
    for order in &orders {
        let order = std::slice::from_ref(order);
        events.extend([("a", order), ("b", order)]);
    }
    events.extend([("a", &["p1"] as &[_]), ("c", &["p1"]), ("b", &["p1"])]);
    events.extend([("a", &["o0"] as &[_]), ("c", &["o0"])]);
    events.extend([("a", &["o1"] as &[_]), ("c", &["o1"]), ("b", &["o1"])]);
    let dfg = DirectlyFollowsMiner::new().mine(&log(&events));
    let all = [
        ("o", "a", "b", 10),
        ("o", "a", "c", 2),
        ("o", "b", "a", 2),
        ("o", "c", "b", 1),
        ("p", "a", "c", 1),
        ("p", "c", "b", 1),
    ];
    assert_eq!(edges(&dfg), all);
    assert_eq!(edges(&dfg.without_rare_edges(0.0)), all);
    assert_eq!(
        edges(&dfg.without_rare_edges(0.2)),
        all,
        "2 of 10 is enough"
    );
    // The edge from a to c stays, as it is the only way to c.
    assert_eq!(edges(&dfg.without_rare_edges(0.3)), all);
}

#[test]
fn a_rare_shortcut_is_dropped() {
    let mut events: Vec<(&str, &[&str])> = Vec::new();
    let orders = ["o0", "o1", "o2", "o3", "o4"];
    for order in &orders {
        let order = std::slice::from_ref(order);
        events.extend([("a", order), ("b", order), ("c", order)]);
    }
    events.extend([("a", &["o9"] as &[_]), ("c", &["o9"])]);
    let dfg = DirectlyFollowsMiner::new().mine(&log(&events));
    assert_eq!(edges(&dfg).len(), 3);
    let expected = [("o", "a", "b", 5), ("o", "b", "c", 5)];
    assert_eq!(edges(&dfg.without_rare_edges(0.5)), expected);
    assert_eq!(edges(&dfg.without_rare_edges(0.2)).len(), 3);
    assert_eq!(pairs(&dfg.without_rare_edges(0.5)), pairs(&dfg));
    // No ratio panics.
    for ratio in [-1.0, 7.0, f64::NAN, f64::INFINITY] {
        assert!(dfg.without_rare_edges(ratio).edges().len() >= 2);
    }
}

/// The strength of the strongest path to each activity, per object type.
fn strengths(dfg: &DFG, from_start: bool) -> BTreeMap<(String, String), u64> {
    let mut found = BTreeMap::new();
    for p in dfg.pairs() {
        let entry = if from_start { p.starts() } else { p.ends() };
        found.insert((p.otype().to_owned(), p.activity().to_owned()), entry);
    }
    // Every round makes paths longer, until nothing changes.
    loop {
        let before = found.clone();
        for (t, a, b, count) in edges(dfg) {
            let (from, to) = if from_start { (a, b) } else { (b, a) };
            let strength = found[&(t.to_owned(), from.to_owned())].min(count);
            let best = found.get_mut(&(t.to_owned(), to.to_owned())).unwrap();
            *best = strength.max(*best);
        }
        if found == before {
            return found;
        }
    }
}

#[test]
fn a_graph_prints_as_tables() {
    let ocel = log(&[("a", &["o1", "i1"]), ("b", &["o1"])]);
    let expected = "\
edges: 1
┌──────┬────────┬────────┬───────┬───────────────┐
│ type ┆ source ┆ target ┆ count ┆ mean duration │
╞══════╪════════╪════════╪═══════╪═══════════════╡
│ o    ┆ a      ┆ b      ┆ 1     ┆ 10µs          │
└──────┴────────┴────────┴───────┴───────────────┘
pairs: 3
";
    let shown = DirectlyFollowsMiner::new().mine(&ocel).to_string();
    assert!(shown.starts_with(expected), "\n{shown}");
}

/// The definitions, evaluated directly on events and their sets of objects.
#[test]
fn random_logs_agree_with_the_definitions() {
    let mut state = 7_u64;
    let mut random = |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) % n
    };
    let names = ["o1", "o2", "i1", "i2", "i3", "f1"];
    for _ in 0..300 {
        let events: Vec<(&str, Vec<&str>)> = (0..random(12))
            .map(|_| {
                let activity = ["a", "b", "c"][random(3) as usize];
                let objects = (0..random(5)).map(|_| names[random(6) as usize]);
                (activity, objects.collect())
            })
            .collect();
        let borrowed: Vec<_> = events.iter().map(|(a, o)| (*a, o.as_slice())).collect();
        let ocel = log(&borrowed);
        let dfg = DirectlyFollowsMiner::new().mine(&ocel);

        let sets: Vec<(&str, BTreeSet<&str>)> = events
            .iter()
            .map(|(a, objects)| (*a, objects.iter().copied().collect()))
            .collect();
        let typed = |set: &BTreeSet<&str>, t: &str| -> Vec<String> {
            let objects = set.iter().filter(|o| o.starts_with(t));
            objects.map(|o| o.to_string()).collect()
        };
        let mut steps = BTreeMap::new();
        for object in names {
            let trace = sets.iter().filter(|(_, set)| set.contains(object));
            let trace: Vec<_> = trace.map(|(a, _)| *a).collect();
            for step in trace.windows(2) {
                *steps.entry((&object[..1], step[0], step[1])).or_insert(0) += 1;
            }
        }
        let found: BTreeMap<_, _> = edges(&dfg)
            .into_iter()
            .map(|(t, a, b, n)| ((t, a, b), n))
            .collect();
        assert_eq!(found, steps, "{events:?}");

        let mut related = BTreeSet::new();
        for (activity, set) in &sets {
            related.extend(set.iter().map(|o| (&o[..1], *activity)));
        }
        let listed: BTreeSet<_> = pairs(&dfg).iter().map(|p| (p.0, p.1)).collect();
        assert_eq!(listed, related, "{events:?}");
        for pair in dfg.pairs() {
            let (t, a) = (pair.otype(), pair.activity());
            let of: Vec<_> = sets.iter().filter(|e| e.0 == a).map(|e| &e.1).collect();
            let with: Vec<_> = of.iter().filter(|s| !typed(s, t).is_empty()).collect();
            let several = with.iter().filter(|s| typed(s, t).len() > 1).count();
            let diverges = with
                .iter()
                .any(|x| with.iter().any(|y| x != y && typed(x, t) == typed(y, t)));
            assert_eq!(pair.involvement().related_events(), with.len() as u64);
            assert_eq!(pair.involvement().convergent_events(), several as u64);
            assert_eq!(
                pair.involvement().deficient_events(),
                (of.len() - with.len()) as u64
            );
            assert_eq!(
                pair.involvement().divergent_events() > 0,
                diverges,
                "{events:?}"
            );

            // What flows in flows out.
            let of_type = edges(&dfg).into_iter().filter(|e| e.0 == t);
            let into = of_type.clone().filter(|e| e.2 == a).map(|e| e.3);
            let out = of_type.filter(|e| e.1 == a).map(|e| e.3);
            let total: usize = with.iter().map(|s| typed(s, t).len()).sum();
            assert_eq!(pair.involvement().participations(), total as u64);
            assert_eq!(
                pair.starts() + into.sum::<u64>(),
                pair.involvement().participations()
            );
            assert_eq!(
                pair.ends() + out.sum::<u64>(),
                pair.involvement().participations()
            );
        }

        for graph in [dfg.without_divergence(), dfg] {
            for ratio in [0.0, 0.4, 1.0, 2.0] {
                let filtered = graph.without_rare_edges(ratio);
                for from_start in [true, false] {
                    let expected = strengths(&graph, from_start);
                    assert_eq!(strengths(&filtered, from_start), expected, "{events:?}");
                }
                let (all, kept) = (edges(&graph), edges(&filtered));
                assert!(kept.iter().all(|e| all.contains(e)));
                for e in &all {
                    let same = all.iter().filter(|x| (x.0, x.1) == (e.0, e.1));
                    let highest = same.map(|x| x.3).max().unwrap();
                    if e.3 as f64 >= ratio * highest as f64 {
                        assert!(kept.contains(e), "{events:?}");
                    }
                }
            }
        }
    }
}
