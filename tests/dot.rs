//! Graphviz output of models.

use oceldb::discovery::DirectlyFollowsMiner;
use oceldb::{OCEL, Timestamp};

fn log() -> OCEL {
    let mut b = OCEL::builder()
        .object("o1", "order")
        .object("o2", "order")
        .object("i1", "item \"big\"");
    for (i, (activity, objects)) in [
        ("place", &["o1", "i1"] as &[_]),
        ("pay", &["o1"]),
        ("place", &["o2"]),
        ("ship", &["o2", "i1"]),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("e{i}");
        b = b.event(&id, activity, Timestamp::from_unix_micros(i as i64));
        for o in objects {
            b = b.link(&id, o, None);
        }
    }
    b.build().unwrap()
}

#[test]
fn a_graph_has_a_start_and_end_for_each_type() {
    let dot = DirectlyFollowsMiner::new().mine(&log()).to_dot();
    assert!(dot.starts_with("digraph DFG {\n") && dot.ends_with("}\n"));
    // Activities, then the start and end of each type, numbered.
    for node in [
        "a1 [label=\"pay\"",
        "s0 [label=\"item \\\"big\\\"\"",
        "e1 [label=\"\"",
    ] {
        assert!(dot.contains(node), "{node} in\n{dot}");
    }
    // Two orders start at place, one item ends at ship.
    assert!(dot.contains("label=\"2\""), "{dot}");
    // 3 edges, 2 starts and 3 ends.
    let arcs = dot.lines().filter(|l| l.contains("->")).count();
    assert_eq!(arcs, 8, "{dot}");
}
