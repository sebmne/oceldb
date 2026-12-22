//! Checks of projection lifetimes and dependencies in repeated paths.

use super::{assert_batches, text, time};
use oceldb::{DataType, Direction, OCEL, Query, Value, query::binding};

fn parallel() -> OCEL {
    OCEL::builder()
        .object("a", "o")
        .object("b", "o")
        .object("c", "o")
        .relation("a", "b", Some("no"))
        .relation("a", "b", Some("yes"))
        .relation("b", "c", Some("yes"))
        .build()
        .unwrap()
}

#[test]
fn a_later_filter_can_distinguish_parallel_relations() {
    let ocel = parallel();
    let rows = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(1, |o| {
            let mut edge = None;
            let relations = o.relations(Direction::Outgoing).filter(|r| {
                edge = Some(r);
                !r.qualifier().is_null()
            });
            let first = edge.unwrap();
            relations
                .targets()
                .targets()
                .filter(|_| first.qualifier().eq("yes"))
        })
        .collect()
        .unwrap();
    assert_eq!(text(&rows, "id"), [Some("c")]);
}

#[test]
fn prior_edge_is_read_in_a_nested_filter() {
    let ocel = parallel();
    let rows = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(1, |o| {
            let mut edge = None;
            let relations = o.relations(Direction::Outgoing).filter(|r| {
                edge = Some(r);
                !r.qualifier().is_null()
            });
            let first = edge.unwrap();
            relations
                .targets()
                .filter(|b| {
                    b.relations(Direction::Outgoing)
                        .filter(|r| r.qualifier().eq(first.qualifier()))
                        .exists()
                })
                .targets()
        })
        .collect()
        .unwrap();
    assert_eq!(text(&rows, "id"), [Some("c")]);
}

#[test]
fn later_state_uses_time_of_earlier_event() {
    let ocel = OCEL::builder()
        .object("a", "o")
        .object("b", "o")
        .object("c", "o")
        .object_field("o", "status", DataType::String)
        .object_value("c", "status", time(1), Value::String("no"))
        .object_value("c", "status", time(2), Value::String("yes"))
        .event("1", "send", time(1))
        .event("2", "send", time(2))
        .link("1", "a", Some("from"))
        .link("2", "a", Some("from"))
        .link("1", "b", Some("to"))
        .link("2", "b", Some("to"))
        .relation("b", "c", None)
        .build()
        .unwrap();
    let rows = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(1, |o| {
            let mut event = None;
            let events = o.events_via("from").filter(|e| {
                event = Some(e);
                e.activity().eq("send")
            });
            let earlier = event.unwrap();
            events
                .objects_via("to")
                .targets()
                .filter(|z| z.value_at("status", earlier.time()).eq("yes"))
        })
        .collect()
        .unwrap();
    assert_eq!(text(&rows, "id"), [Some("c")]);
}

#[test]
fn projection_sets_are_local_to_each_input_and_binding() {
    let ocel = OCEL::builder()
        .object("a", "o")
        .object("b", "o")
        .object("x", "o")
        .relation("a", "x", None)
        .relation("b", "x", None)
        .relation("x", "a", None)
        .relation("x", "b", None)
        .build()
        .unwrap();
    let rows = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(2, |o| o.targets().targets().filter(|y| !y.id().eq(o.id())))
        .collect()
        .unwrap();
    assert_eq!(text(&rows, "id"), [Some("b"), Some("a")]);
    let start = binding::object("start");
    let rows = Query::new(&ocel)
        .objects()
        .with_ids(["a", "b"])
        .bind(start)
        .reachable(1, |o| {
            o.targets().targets().filter(|y| !y.id().eq(start.id()))
        })
        .collect()
        .unwrap();
    assert_eq!(text(&rows, "id"), [Some("b"), Some("a")]);
}

#[test]
fn a_suspended_expansion_preserves_order_across_batches() {
    let mut builder = OCEL::builder()
        .object("a", "root")
        .object("b", "inner")
        .relation("a", "b", None)
        .relation("a", "b", None);
    for i in 0..8193 {
        let n = i.to_string();
        builder = builder.object(&n, "o").relation("b", &n, None);
    }
    let ocel = builder.build().unwrap();
    let path = Query::new(&ocel)
        .objects()
        .with_id("a")
        .reachable(3, |o| o.targets().targets());
    assert_batches(&path, &[4096, 4096, 1]);
}

#[test]
fn the_same_ordered_fibre_endpoint_can_match_again_on_the_next_input() {
    let ocel = OCEL::builder()
        .object("a", "o")
        .object("b", "o")
        .object("x", "o")
        .relation("x", "a", None)
        .relation("x", "a", None)
        .relation("x", "b", None)
        .event("e", "send", time(0))
        .link("e", "a", None)
        .link("e", "a", None)
        .link("e", "b", None)
        .build()
        .unwrap();
    let start = Query::new(&ocel).objects().with_id("a");
    let via_event = start
        .clone()
        .reachable(2, |o| o.events().objects().filter(|y| !y.id().eq(o.id())));
    let via_source = start.reachable(2, |o| o.sources().targets().filter(|y| !y.id().eq(o.id())));
    for path in [via_event, via_source] {
        assert_eq!(text(&path.collect().unwrap(), "id"), [Some("b"), Some("a")]);
    }
}

#[test]
fn nested_searches_preserve_first_encounter_order_after_convergence() {
    let ocel = OCEL::builder()
        .object("a", "o")
        .object("b", "o")
        .object("c", "o")
        .object("d", "o")
        .object("e", "o")
        .relation("a", "c", None)
        .relation("a", "b", None)
        .relation("a", "c", None)
        .relation("c", "e", None)
        .relation("b", "e", None)
        .relation("b", "d", None)
        .build()
        .unwrap();
    let start = Query::new(&ocel).objects().with_id("a");
    let expected = start.clone().targets().targets().collect().unwrap();
    let path = start
        .filter(|o| o.reachable(1, |x| x.targets().targets()).exactly(2))
        .reachable(1, |o| o.reachable(1, |x| x.targets().targets()));
    assert_eq!(path.collect().unwrap(), expected);
}
