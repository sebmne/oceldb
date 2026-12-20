//! The object-centric directly-follows graph.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use oceldb::discovery::OCDFG;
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

fn edges(dfg: &OCDFG) -> Vec<(&str, &str, &str, u64)> {
    dfg.edges()
        .map(|e| {
            let (source, target) = (e.source().name(), e.target().name());
            (e.otype().name(), source, target, e.count())
        })
        .collect()
}

/// Type and activity with the related, convergent, deficient and divergent
/// events.
fn pairs(dfg: &OCDFG) -> Vec<(&str, &str, [u64; 4])> {
    dfg.pairs()
        .map(|p| {
            let counts = [
                p.related_events(),
                p.convergent_events(),
                p.deficient_events(),
                p.divergent_events(),
            ];
            (p.otype().name(), p.activity().name(), counts)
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
    let dfg = OCDFG::discover(&ocel);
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
    assert_eq!(
        (place.otype().name(), place.activity().name()),
        ("i", "place")
    );
    assert_eq!((place.participations(), place.related_events()), (2, 1));
    assert_eq!((place.starts(), place.ends()), (2, 0));
}

#[test]
fn several_links_to_one_event_are_one_participation() {
    let ocel = log(&[("a", &["o1", "o1"]), ("b", &["o1", "o1", "o1"])]);
    let dfg = OCDFG::discover(&ocel);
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
    let dfg = OCDFG::discover(&ocel);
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
    let dfg = OCDFG::discover(&ocel);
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
    assert_eq!(pairs(&OCDFG::discover(&ocel)), expected);
}

#[test]
fn logs_without_steps_have_no_edges() {
    let empty = OCEL::builder().build().unwrap();
    let dfg = OCDFG::discover(&empty);
    assert_eq!((dfg.edges().len(), dfg.pairs().len()), (0, 0));

    let ocel = OCEL::builder()
        .object("o1", "order")
        .event("e1", "idle", t(0))
        .build()
        .unwrap();
    let dfg = OCDFG::discover(&ocel);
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
    let dfg = OCDFG::discover(&builder.build().unwrap());
    let edge = dfg.edges().next().unwrap();
    assert_eq!(edge.count(), 3);
    assert_eq!(edge.mean_duration(), Duration::from_micros(u64::MAX));
    assert_eq!(edge.max_duration(), edge.mean_duration());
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
    let shown = OCDFG::discover(&ocel).to_string();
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
        let dfg = OCDFG::discover(&ocel);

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
            let (t, a) = (pair.otype().name(), pair.activity().name());
            let of: Vec<_> = sets.iter().filter(|e| e.0 == a).map(|e| &e.1).collect();
            let with: Vec<_> = of.iter().filter(|s| !typed(s, t).is_empty()).collect();
            let several = with.iter().filter(|s| typed(s, t).len() > 1).count();
            let diverges = with
                .iter()
                .any(|x| with.iter().any(|y| x != y && typed(x, t) == typed(y, t)));
            assert_eq!(pair.related_events(), with.len() as u64);
            assert_eq!(pair.convergent_events(), several as u64);
            assert_eq!(pair.deficient_events(), (of.len() - with.len()) as u64);
            assert_eq!(pair.divergent_events() > 0, diverges, "{events:?}");

            // What flows in flows out.
            let of_type = edges(&dfg).into_iter().filter(|e| e.0 == t);
            let into = of_type.clone().filter(|e| e.2 == a).map(|e| e.3);
            let out = of_type.filter(|e| e.1 == a).map(|e| e.3);
            let total: usize = with.iter().map(|s| typed(s, t).len()).sum();
            assert_eq!(pair.participations(), total as u64);
            assert_eq!(pair.starts() + into.sum::<u64>(), pair.participations());
            assert_eq!(pair.ends() + out.sum::<u64>(), pair.participations());
        }
    }
}
