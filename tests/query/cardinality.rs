//! Cardinalities count distinct final records per outer match.

use super::{assert_batches, orders, text, time};
use oceldb::query::binding;
use oceldb::{
    Direction::{Incoming, Outgoing},
    OCEL, Query, QueryError,
};

#[test]
fn parallel_edges_count_separately_but_their_endpoint_counts_once() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query
        .events()
        .filter(|e| e.links().exactly(3))
        .filter(|e| e.links().with_qualifier("main").exactly(2))
        .filter(|e| e.objects_via("main").exactly(1))
        .filter(|e| e.objects().exactly(2));
    assert_eq!(text(&events.collect().unwrap(), "id"), [Some("a")]);

    let items = query
        .objects()
        .filter(|o| o.relations(Incoming).exactly(4))
        .filter(|o| o.relations(Incoming).with_qualifier("contains").exactly(2))
        .filter(|o| o.sources_via("contains").exactly(1))
        .filter(|o| o.sources().exactly(3))
        .filter(|o| o.targets().exactly(1));
    assert_eq!(text(&items.collect().unwrap(), "id"), [Some("i")]);
}

#[test]
fn time_and_activity_filters_apply_before_counting_destinations() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let shipped = query
        .objects()
        .with_otype("order")
        .filter(|o| o.events().with_activity("ship").exactly(1));
    assert_eq!(
        text(&shipped.collect().unwrap(), "id"),
        [Some("a"), Some("b")]
    );
    let paid_first = shipped.filter(|o| {
        o.events()
            .with_activity("ship")
            .filter(|ship| {
                ship.objects()
                    .events()
                    .with_activity("pay")
                    .before(ship.time())
                    .exactly(1)
            })
            .exactly(1)
    });
    assert_eq!(text(&paid_first.collect().unwrap(), "id"), [Some("a")]);
}

#[test]
fn repeated_walks_to_the_same_links_and_relations_use_occurrence_identity() {
    let ocel = orders();
    let query = Query::new(&ocel);
    // Two links lead from shipment a to order a. Each walk reaches the same
    // three links and two outgoing relations, including parallel copies.
    let events = query
        .events()
        .filter(|e| e.objects_via("main").links().exactly(3))
        .filter(|e| e.objects_via("main").relations(Outgoing).exactly(2))
        .filter(|e| e.objects_via("main").targets().exactly(1));
    assert_eq!(text(&events.collect().unwrap(), "id"), [Some("a")]);
}

#[test]
fn overlapping_searches_count_shared_objects_and_their_edges_once() {
    let ocel = OCEL::builder()
        .object("a", "start")
        .object("b", "middle")
        .object("c", "middle")
        .object("d", "shared")
        .relation("a", "b", None)
        .relation("a", "c", None)
        .relation("b", "d", None)
        .relation("c", "d", None)
        .relation("d", "a", None)
        .relation("d", "a", None)
        .build()
        .unwrap();
    let start = Query::new(&ocel).objects().with_id("a");
    // One search visits d once. Its two parallel edges are distinct.
    let single = start
        .clone()
        .filter(|o| {
            o.reachable(2, |x| x.targets())
                .with_otype("shared")
                .exactly(1)
        })
        .filter(|o| {
            o.reachable(2, |x| x.targets())
                .relations(Outgoing)
                .exactly(4)
        });
    assert_batches(&single, &[1]);

    // Independent searches from b and c both visit d and its two edges.
    let overlapping = start
        .filter(|o| o.targets().reachable(1, |x| x.targets()).exactly(1))
        .filter(|o| o.reachable(1, |x| x.targets()).targets().at_most(1))
        .filter(|o| {
            o.reachable(1, |x| x.targets())
                .reachable(1, |x| x.targets())
                .relations(Outgoing)
                .exactly(2)
        });
    assert_batches(&overlapping, &[1]);
}

#[test]
fn a_correlated_filter_can_leave_repeated_inputs_to_the_same_fibre() {
    let ocel = orders();
    let events = Query::new(&ocel).events().with_id("a").filter(|e| {
        let mut link = None;
        let links = e.links().filter(|l| {
            link = Some(l);
            l.qualifier().eq("main")
        });
        // Both main links reach the same order. Their qualifier is still
        // needed after the endpoint, so both witnesses enter the last hop.
        let earlier = link.unwrap();
        links
            .objects()
            .links()
            .filter(|l| l.qualifier().eq(earlier.qualifier()))
            .exactly(2)
    });
    assert_batches(&events, &[1]);
}

#[test]
fn thresholds_match_the_distinct_events_reached_over_several_hops() {
    let ocel = OCEL::builder()
        .object("a", "order")
        .object("b", "order")
        .object("c", "order")
        .object("x", "item")
        .object("y", "item")
        .relation("a", "x", None)
        .relation("a", "y", None)
        .relation("b", "x", None)
        .event("shared", "ship", time(0))
        .event("other", "ship", time(1))
        .link("shared", "x", None)
        .link("shared", "y", None)
        .link("other", "y", None)
        .build()
        .unwrap();
    let orders = Query::new(&ocel).objects().with_otype("order");
    // Order a reaches two shipments, b reaches one, c reaches none.
    for (n, exact, minimum, maximum) in [
        (0, "c", "abc", "c"),
        (1, "b", "ab", "bc"),
        (2, "a", "a", "abc"),
        (3, "", "", "abc"),
        (usize::MAX, "", "", "abc"),
    ] {
        for (path, expected) in [
            (
                orders.clone().filter(|o| o.targets().events().exactly(n)),
                exact,
            ),
            (
                orders.clone().filter(|o| o.targets().events().at_least(n)),
                minimum,
            ),
            (
                orders.clone().filter(|o| o.targets().events().at_most(n)),
                maximum,
            ),
        ] {
            let batch = path.collect().unwrap();
            let ids: String = text(&batch, "id").into_iter().map(Option::unwrap).collect();
            assert_eq!(ids, expected, "threshold {n}");
        }
    }
}

#[test]
fn counts_are_local_to_each_binding_and_leave_the_outer_walk_in_place() {
    let ocel = orders();
    let initial = binding::event("start");
    let paths = Query::new(&ocel)
        .events()
        .bind(initial)
        .links()
        .bind("edge")
        .objects()
        .filter(|o| o.events().excluding(initial).exactly(1))
        .filter(|o| o.events().matching(initial).at_least(1));
    let batch = paths.collect().unwrap();
    assert_eq!(
        text(&batch, "start.id"),
        [Some("p"), Some("p"), Some("b"), Some("a"), Some("a")]
    );
    assert_eq!(
        text(&batch, "id"),
        [Some("a"), Some("b"), Some("b"), Some("a"), Some("a")]
    );
    assert_batches(&paths, &[5]);
    // Payment p ties with shipment b. Only the shipment of a is strictly later.
    let later = paths.filter(|o| o.events().after(initial.time()).exactly(1));
    let batch = later.collect().unwrap();
    assert_eq!(text(&batch, "start.id"), [Some("p")]);
    assert_eq!(text(&batch, "id"), [Some("a")]);
}

#[test]
fn zero_and_one_agree_with_absence_and_existence_even_on_unknown_qualifiers() {
    let ocel = orders();
    let objects = Query::new(&ocel).objects();
    for q in ["main", "", "unknown"] {
        let present = objects.clone().with(|o| o.events_via(q)).collect().unwrap();
        let absent = objects
            .clone()
            .without(|o| o.events_via(q))
            .collect()
            .unwrap();
        assert_eq!(
            objects
                .clone()
                .filter(|o| o.events_via(q).at_least(1))
                .collect()
                .unwrap(),
            present
        );
        assert_eq!(
            objects
                .clone()
                .filter(|o| o.links().with_qualifier(q).exactly(0))
                .collect()
                .unwrap(),
            absent
        );
        assert_eq!(
            objects
                .clone()
                .filter(|o| o.events_via(q).at_most(0))
                .collect()
                .unwrap(),
            absent
        );
        assert_eq!(present.num_rows() + absent.num_rows(), 4);
    }
    let links = objects.links().filter(|l| l.objects().exactly(1));
    assert_batches(&links, &[6]);
}

#[test]
fn counts_combine_directly_with_existence_and_scalar_conditions() {
    let ocel = orders();
    let orders = Query::new(&ocel)
        .objects()
        .filter(|o| {
            o.otype()
                .eq("order")
                .and(o.events().exactly(2))
                .and(!o.links().at_least(3))
                .and(o.targets().exists())
        })
        .collect()
        .unwrap();
    assert_eq!(text(&orders, "id"), [Some("b")]);
}

#[test]
fn compound_conditions_and_reversed_id_lookups_preserve_counts() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query
        .events()
        .filter(|e| e.objects().exactly(2).or(e.links().exactly(0)));
    assert_eq!(
        text(&events.collect().unwrap(), "id"),
        [Some("p"), Some("a"), Some("idle")]
    );
    let item = events.objects().with_id("i").collect().unwrap();
    assert_eq!(text(&item, "id"), [Some("i")]);
}

#[test]
fn even_vacuous_thresholds_validate_the_entire_path() {
    let ocel = orders();
    let objects = Query::new(&ocel).objects().with_id("absent");
    let invalid = objects
        .clone()
        .filter(|o| o.events().with_activity("typo").at_least(0));
    assert!(matches!(
        invalid.batches(),
        Err(QueryError::UnknownActivity(_))
    ));
    let missing = binding::event("missing");
    let invalid = objects.filter(|o| o.events().after(missing.time()).at_most(usize::MAX));
    assert!(matches!(invalid.collect(), Err(QueryError::InvalidPlan(_))));
}

#[test]
fn cardinality_and_existence_share_the_nesting_limit() {
    let ocel = orders();
    let nested = |n| {
        Query::new(&ocel).events().filter(|e| {
            let mut p = e.id().eq("b");
            for i in 0..n {
                let path = e.objects_via("main").with_id("b").filter(|_| p);
                p = if i % 2 == 0 {
                    path.exactly(1)
                } else {
                    path.exists()
                };
            }
            p
        })
    };
    assert_eq!(nested(64).collect().unwrap().num_rows(), 1);
    assert!(matches!(
        nested(65).collect(),
        Err(QueryError::InvalidPlan(_))
    ));
}

#[test]
fn distinct_counts_survive_a_batch_boundary_and_grow_past_inline_storage() {
    let mut builder = OCEL::builder().object("shared", "item");
    for i in 0..4097 {
        let id = i.to_string();
        builder = builder
            .event(&id, "ship", time(i))
            .link(&id, "shared", None)
            .link(&id, "shared", None);
    }
    let ocel = builder.build().unwrap();
    let query = Query::new(&ocel);
    let events = query.events().filter(|e| e.objects().exactly(1));
    assert_batches(&events, &[4096, 1]);
    let objects = query.objects().filter(|o| o.events().exactly(4097));
    assert_batches(&objects, &[1]);
}
