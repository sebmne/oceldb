//! Repeated object paths, projection scope and streaming.

use super::{assert_batches, text, time};
use arrow_array::RecordBatch;
use oceldb::query::{ObjectVar, Path, Var, binding};
use oceldb::{Filter, OCEL, Query, QueryError};
use std::collections::BTreeSet;

fn ids<'a>(batch: &'a RecordBatch, name: &str) -> Vec<&'a str> {
    text(batch, name).into_iter().map(Option::unwrap).collect()
}

fn graph() -> OCEL {
    OCEL::builder()
        .object("a", "root")
        .object("b", "inner")
        .object("c", "inner")
        .object("d", "leaf")
        .relation("a", "b", Some("in"))
        .relation("a", "b", Some("in"))
        .relation("a", "c", Some("in"))
        .relation("b", "d", Some("in"))
        .relation("c", "d", Some("in"))
        .relation("d", "a", Some("back"))
        .event("e", "mail", time(1))
        .link("e", "a", Some("FROM"))
        .link("e", "b", Some("TO"))
        .link("e", "b", Some("TO"))
        .event("f", "mail", time(2))
        .link("f", "b", Some("FROM"))
        .link("f", "d", Some("TO"))
        .build()
        .unwrap()
}

#[test]
fn a_self_loop_beyond_the_start_emits_its_target_once() {
    let ocel = OCEL::builder()
        .object("a", "node")
        .object("b", "node")
        .relation("a", "b", None)
        .relation("b", "b", None)
        .build()
        .unwrap();

    let reached = Query::new(&ocel).objects().reachable(3, |o| o.targets());
    assert_eq!(ids(&reached.collect().unwrap(), "id"), ["b"]);
    assert_batches(&reached, &[1]);

    let filtered = Filter::new(&ocel).keep(|_| reached).build().unwrap();
    assert_eq!(
        filtered.objects().map(|o| o.id()).collect::<Vec<_>>(),
        ["b"]
    );
}

#[test]
fn positive_steps_include_the_origin_only_on_a_cycle() {
    let ocel = graph();
    let start = || Query::new(&ocel).objects().with_id("a");
    let reach = |n| start().reachable(n, |o| o.targets()).collect().unwrap();
    assert_eq!(reach(0).num_rows(), 0);
    assert_eq!(reach(1), start().targets().collect().unwrap());
    assert_eq!(ids(&reach(2), "id"), ["b", "c", "d"]);
    assert_eq!(ids(&reach(usize::MAX), "id"), ["b", "c", "d", "a"]);

    let backwards = start().reachable(2, |o| o.sources()).collect().unwrap();
    assert_eq!(ids(&backwards, "id"), ["d", "b", "c"]);
}

#[test]
fn zero_steps_still_validate_the_path() {
    let ocel = graph();
    let empty = Query::new(&ocel).objects().reachable(0, |o| o.targets());
    assert_batches(&empty, &[]);
    let invalid = empty.reachable(0, |o| o.targets().with_otype("invalid"));
    assert!(matches!(
        invalid.collect(),
        Err(QueryError::UnknownOType(_))
    ));
    assert!(matches!(
        invalid.batches(),
        Err(QueryError::UnknownOType(_))
    ));
}

#[test]
fn zero_depth_preserves_the_output_schema_and_validates_the_suffix() {
    let ocel = graph();
    let path = |depth| {
        Query::new(&ocel)
            .objects()
            .bind("start")
            .reachable(depth, |o| o.targets())
            .bind("destination")
            .events()
    };
    let empty = path(0);
    let expected = path(1).collect().unwrap().slice(0, 0);
    assert_eq!(empty.collect().unwrap(), expected);
    assert_batches(&empty, &[]);
    let invalid = empty.with_activity("typo");
    assert!(matches!(
        invalid.collect(),
        Err(QueryError::UnknownActivity(_))
    ));
    assert!(matches!(
        invalid.batches(),
        Err(QueryError::UnknownActivity(_))
    ));
}

#[test]
fn zero_depth_is_empty_only_in_its_own_scope() {
    let ocel = graph();
    let roots = Query::new(&ocel).objects();
    let all = roots
        .clone()
        .without(|o| o.reachable(0, |x| x.targets()))
        .filter(|o| o.targets().reachable(0, |x| x.sources()).exactly(0));
    assert_eq!(all.collect().unwrap(), roots.clone().collect().unwrap());
    let one = roots
        .clone()
        .filter(|o| o.reachable(0, |x| x.targets()).exists().or(o.id().eq("a")));
    assert_eq!(ids(&one.collect().unwrap(), "id"), ["a"]);
    let none = roots.reachable(3, |o| o.targets().reachable(0, |x| x.targets()));
    assert_batches(&none, &[]);
}

#[test]
fn one_step_projects_after_correlated_filters_and_resets_per_binding() {
    let ocel = graph();
    let starts = Query::new(&ocel).objects().with_otype("inner");
    // Both b and c reach d. The first witness must not hide the second.
    let only_c = starts
        .clone()
        .reachable(1, |o| o.targets().filter(|_| o.id().eq("c")));
    assert_eq!(ids(&only_c.collect().unwrap(), "id"), ["d"]);
    let pairs = starts.bind("start").reachable(1, |o| o.targets_via("in"));
    let rows = pairs.collect().unwrap();
    assert_eq!(ids(&rows, "start.id"), ["b", "c"]);
    assert_eq!(ids(&rows, "id"), ["d", "d"]);
}

#[test]
fn a_single_step_witness_respects_qualifiers_and_endpoint_filters() {
    let ocel = graph();
    let roots = Query::new(&ocel).objects();
    let back = roots
        .clone()
        .with(|o| o.reachable(1, |x| x.targets_via("back")));
    assert_eq!(ids(&back.collect().unwrap(), "id"), ["d"]);
    let no_leaf = roots.without(|o| o.reachable(1, |x| x.targets().with_otype("leaf")));
    assert_eq!(ids(&no_leaf.collect().unwrap(), "id"), ["a", "d"]);
}

#[test]
fn filters_inside_the_step_control_which_objects_can_be_crossed() {
    let ocel = graph();
    let start = || Query::new(&ocel).objects().with_id("a");
    let through = start().reachable(8, |o| o.targets_via("in"));
    assert_eq!(
        ids(&through.clone().collect().unwrap(), "id"),
        ["b", "c", "d"]
    );
    assert_eq!(
        ids(&through.with_otype("leaf").collect().unwrap(), "id"),
        ["d"]
    );
    let blocked = start().reachable(2, |o| o.targets_via("in").with_otype("leaf"));
    assert_eq!(blocked.collect().unwrap().num_rows(), 0);
    let linked = start().reachable(2, |o| o.targets().with(|x| x.events()));
    assert_eq!(ids(&linked.collect().unwrap(), "id"), ["b", "d"]);
}

#[test]
fn one_step_can_span_events_or_multiple_relations() {
    let ocel = graph();
    let start = || Query::new(&ocel).objects().with_id("a");
    let mut builds = 0;
    let mail = start().reachable(2, |o| {
        builds += 1;
        o.events_via("FROM").objects_via("TO")
    });
    assert_eq!(ids(&mail.collect().unwrap(), "id"), ["b", "d"]);
    assert_batches(&mail, &[2]);
    assert_eq!(builds, 1);
    let pairs = start().reachable(2, |o| o.targets().targets());
    assert_eq!(ids(&pairs.collect().unwrap(), "id"), ["d", "b", "c"]);
}

#[test]
fn relative_paths_count_endpoints_and_resume_the_outer_search() {
    let ocel = graph();
    let objects = Query::new(&ocel).objects();
    let matches = objects
        .clone()
        .with_id("a")
        .filter(|o| o.reachable(3, |x| x.targets()).exactly(4))
        .filter(|o| {
            o.reachable(3, |x| x.targets())
                .with_otype("inner")
                .at_least(2)
        })
        .filter(|o| o.targets().reachable(2, |x| x.targets()).exactly(2))
        .without(|o| {
            o.reachable(2, |x| x.targets())
                .filter(|y| y.id().eq(o.id()))
        });
    assert_eq!(ids(&matches.collect().unwrap(), "id"), ["a"]);
    let nested = objects
        .with_id("a")
        .reachable(2, |o| o.reachable(2, |x| x.targets()))
        .with(|o| o.reachable(3, |x| x.targets()).with_id("a"));
    assert_eq!(ids(&nested.collect().unwrap(), "id"), ["b", "c", "d", "a"]);
}

#[test]
fn step_filters_can_read_the_retained_start() {
    let ocel = graph();
    let start = binding::object("start");
    let result = Query::new(&ocel)
        .objects()
        .with_otype("inner")
        .bind(start)
        .reachable(3, |o| o.targets().filter(|x| !x.id().eq(start.id())))
        .bind("other")
        .collect()
        .unwrap();
    assert_eq!(ids(&result, "start.id"), ["b", "b", "b", "c", "c", "c"]);
    assert_eq!(ids(&result, "other.id"), ["d", "a", "c", "d", "a", "b"]);
}

#[test]
fn an_id_lookup_cannot_reverse_a_repeated_prefix() {
    let ocel = graph();
    let result = Query::new(&ocel)
        .objects()
        .with_otype("root")
        .reachable(2, |o| o.targets())
        .targets()
        .with_id("a")
        .collect()
        .unwrap();
    assert_eq!(ids(&result, "id"), ["a"]);
}

#[test]
fn the_depth_limit_counts_nested_programs_and_not_iterations() {
    fn nested(o: Var<'_, ObjectVar>, levels: usize) -> Path<'_, ObjectVar> {
        if levels == 0 {
            o.targets()
        } else {
            o.reachable(1, |x| nested(x, levels - 1))
        }
    }
    let ocel = graph();
    let start = || Query::new(&ocel).objects().with_id("a");
    let valid = start().reachable(usize::MAX, |o| nested(o, 63));
    assert_eq!(valid.collect().unwrap().num_rows(), 4);
    let invalid = start().filter(|o| nested(o, 64).exists());
    assert!(matches!(invalid.collect(), Err(QueryError::InvalidPlan(_))));
    let invalid = start().reachable(1, |o| nested(o, 64));
    assert!(matches!(invalid.batches(), Err(QueryError::InvalidPlan(_))));
}

#[test]
fn shared_expansion_is_scoped_and_respects_remaining_depth() {
    let ocel = OCEL::builder()
        .object("a", "start")
        .object("b", "start")
        .object("c", "inner")
        .object("d", "inner")
        .object("x", "inner")
        .relation("a", "x", None)
        .relation("x", "b", None)
        .relation("b", "c", None)
        .relation("c", "d", None)
        .build()
        .unwrap();
    let roots = Query::new(&ocel).objects().with_otype("start");
    // Starting at a reaches b with one step left. Starting at b must
    // expand it again to find d, even though c was already emitted.
    let union = roots
        .clone()
        .reachable(3, |x| x.targets())
        .collect()
        .unwrap();
    assert_eq!(ids(&union, "id"), ["x", "b", "c", "d"]);
    let pairs = roots
        .bind("start")
        .reachable(4, |x| x.targets())
        .bind("end")
        .collect()
        .unwrap();
    assert_eq!(ids(&pairs, "start.id"), ["a", "a", "a", "a", "b", "b"]);
    assert_eq!(ids(&pairs, "end.id"), ["x", "b", "c", "d", "c", "d"]);
}

#[test]
fn shared_search_state_resets_when_an_earlier_binding_changes() {
    let ocel = graph();
    // Both parents lead to d. Its expansion must run once for each parent.
    let pairs = Query::new(&ocel)
        .objects()
        .with_otype("inner")
        .bind("parent")
        .targets()
        .reachable(2, |o| o.targets())
        .bind("end")
        .collect()
        .unwrap();
    assert_eq!(ids(&pairs, "parent.id"), ["b", "b", "b", "c", "c", "c"]);
    assert_eq!(ids(&pairs, "end.id"), ["a", "b", "c", "a", "b", "c"]);
}

#[test]
fn batches_resume_an_open_fibre_before_expanding_the_next_depth() {
    let mut builder = OCEL::builder().object("a", "node").object("end", "node");
    for i in 0..8193 {
        let id = format!("i{i:05}");
        builder = builder
            .object(&id, "node")
            .relation("a", &id, None)
            .relation(&id, "end", None);
    }
    let ocel = builder.build().unwrap();
    let query = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(2, |x| x.targets());
    assert_batches(&query, &[4096, 4096, 2]);
}

#[test]
fn all_three_node_graphs_agree_with_boolean_powers() {
    let mut builder = OCEL::builder();
    let id = |g: usize, i: usize| format!("{}", g * 3 + i);
    // Encode the nine possible edges as bits. Put all 512 graphs in
    // disjoint components of one OCEL so each depth needs just two queries.
    for g in 0..512 {
        for i in 0..3 {
            builder = builder.object(&id(g, i), "x");
        }
        for i in 0..3 {
            for j in 0..3 {
                if g & (1 << (3 * i + j)) != 0 {
                    builder = builder.relation(&id(g, i), &id(g, j), None);
                }
            }
        }
    }
    let ocel = builder.build().unwrap();
    let query = Query::new(&ocel);
    for depth in 0..=4 {
        let output = query
            .objects()
            .bind("start")
            .reachable(depth, |x| x.targets())
            .bind("end")
            .collect()
            .unwrap();
        let mut actual = BTreeSet::new();
        for (a, b) in ids(&output, "start.id")
            .into_iter()
            .zip(ids(&output, "end.id"))
        {
            assert!(actual.insert((a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap())));
        }
        // Multiply by the adjacency matrix once per step, including
        // revisits, and union the results of all positive powers.
        let mut expected = BTreeSet::new();
        for g in 0..512usize {
            for i in 0..3 {
                let mut frontier = 1usize << i;
                for _ in 0..depth {
                    let mut next = 0;
                    for u in 0..3 {
                        if frontier & (1 << u) != 0 {
                            next |= (g >> (3 * u)) & 7;
                        }
                    }
                    for v in 0..3 {
                        if next & (1 << v) != 0 {
                            expected.insert((3 * g + i, 3 * g + v));
                        }
                    }
                    frontier = next;
                }
            }
        }
        assert_eq!(actual, expected);
        let output = query
            .objects()
            .reachable(depth, |x| x.targets())
            .collect()
            .unwrap();
        let goals = expected.iter().map(|(_, b)| *b).collect::<BTreeSet<_>>();
        assert_eq!(output.num_rows(), goals.len());
        assert_eq!(
            ids(&output, "id")
                .iter()
                .map(|v| v.parse::<usize>().unwrap())
                .collect::<BTreeSet<_>>(),
            goals
        );
    }
}

#[test]
fn short_circuiting_a_search_discards_queued_inputs_and_visited_objects() {
    let ocel = OCEL::builder()
        .object("a", "start")
        .object("b", "start")
        .object("c", "start")
        .object("x", "inner")
        .object("y", "inner")
        .object("z", "inner")
        .relation("a", "x", None)
        .relation("a", "y", None)
        .relation("x", "z", None)
        .relation("c", "x", None)
        .build()
        .unwrap();
    // a stops with pending work. b cannot inherit it, and c must visit x again.
    let starts = Query::new(&ocel).objects().with_otype("start");
    let any = starts.clone().with(|s| s.reachable(3, |o| o.targets()));
    let two = starts.filter(|s| s.reachable(2, |o| o.targets()).at_least(2));
    for path in [any, two] {
        assert_eq!(ids(&path.collect().unwrap(), "id"), ["a", "c"]);
        assert_batches(&path, &[2]);
    }
}

#[test]
fn an_id_lookup_only_makes_the_first_search_single_source() {
    let ocel = graph();
    let result = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(1, |o| o.targets())
        .reachable(2, |o| o.targets())
        .collect()
        .unwrap();
    // Both b and c lead to d. The second search must share its output set.
    assert_eq!(ids(&result, "id"), ["d", "a"]);
}

#[test]
fn layers_with_different_widths_stop_at_the_requested_depth() {
    let mut builder = OCEL::builder();
    for id in ["s", "a", "b", "c", "d", "e", "f", "g", "h"] {
        builder = builder.object(id, "node");
    }
    for (from, to) in [
        ("s", "a"),
        ("s", "b"),
        ("s", "c"),
        ("a", "d"),
        ("a", "e"),
        ("b", "d"),
        ("c", "s"),
        ("d", "f"),
        ("e", "g"),
        ("f", "h"),
    ] {
        builder = builder.relation(from, to, None);
    }
    let ocel = builder.build().unwrap();
    let starts = Query::new(&ocel).objects().with_id("s");
    let result = starts.reachable(3, |o| o.targets()).collect().unwrap();
    assert_eq!(ids(&result, "id"), ["a", "b", "c", "d", "e", "s", "f", "g"]);
}

#[test]
fn shared_depths_preserve_long_routes_across_the_byte_boundary() {
    // Select by type so the planner cannot assume a single start.
    let mut builder = OCEL::builder().object("0", "start");
    for i in 1..=300 {
        let id = i.to_string();
        builder = builder
            .object(&id, "node")
            .relation(&(i - 1).to_string(), &id, None);
    }
    let ocel = builder.build().unwrap();
    let starts = Query::new(&ocel).objects().with_otype("start");
    for depth in [255, 256, 257, usize::MAX] {
        let rows = starts
            .clone()
            .reachable(depth, |o| o.targets())
            .collect()
            .unwrap();
        assert_eq!(rows.num_rows(), depth.min(300));
    }
}
