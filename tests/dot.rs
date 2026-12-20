//! Graphviz output of models.

use oceldb::discovery::{DirectlyFollowsMiner, InductiveMiner};
use oceldb::models::ProcessTree as T;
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

#[test]
fn a_tree_keeps_the_order_of_its_children() {
    let tree = T::sequence([
        T::activity("a"),
        T::looping(T::activity("b"), T::tau()),
        T::activity("<c>"),
    ]);
    let dot = tree.to_dot();
    let expected = [
        "  n0 [label=\"→\"",
        "  n1 [label=<<b>a</b>>",
        "  n0 -> n1;",
        "  n2 [label=\"↺\"",
        "  n0 -> n2;",
        "  n3 [label=<<b>b</b>>",
        "  n2 -> n3;",
        "  n4 [label=\"τ\"",
        "  n2 -> n4 [style=dashed];",
        "  n5 [label=<<b>&lt;c&gt;</b>>",
        "  n0 -> n5;",
    ];
    let lines: Vec<&str> = dot
        .lines()
        .filter(|l| l.starts_with("  n") && !l.starts_with("  node"))
        .collect();
    assert_eq!(lines.len(), expected.len(), "{dot}");
    for (line, start) in lines.iter().zip(expected) {
        assert!(line.starts_with(start), "{line} should start with {start}");
    }
}

#[test]
fn annotated_leaves_show_their_types() {
    let dot = InductiveMiner::new()
        .mine(&DirectlyFollowsMiner::new().mine(&log()))
        .to_dot();
    assert!(dot.contains("item &quot;big&quot;</font>"), "{dot}");
    assert!(dot.contains("deficient"), "{dot}");
}
