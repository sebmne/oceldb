//! ID lists select a subsequence of the traversal in encounter order.

use super::{assert_batches, orders, text, time};
use oceldb::query::{Scalar, binding};
use oceldb::{OCEL, Query, QueryError};

#[test]
fn root_lists_preserve_scan_order_across_ties_and_types() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query.events().with_ids(["a", "missing", "b", "p", "a"]);
    assert_eq!(
        text(&events.collect().unwrap(), "id"),
        [Some("p"), Some("b"), Some("a")]
    );
    assert_batches(&events, &[3]);

    let objects = query.objects().with_ids(["alone", "b", "i", "b", "p"]);
    assert_eq!(
        text(&objects.collect().unwrap(), "id"),
        [Some("b"), Some("i"), Some("alone")]
    );
    assert_batches(&objects, &[3]);
}

#[test]
fn other_root_restrictions_still_apply() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query
        .events()
        .with_activity("ship")
        .with_ids(["p", "a", "b"])
        .before(time(10));
    assert_eq!(text(&events.collect().unwrap(), "id"), [Some("b")]);

    let objects = query
        .objects()
        .with_ids(["b", "a", "i"])
        .with_ids(["i", "a", "alone"])
        .with_otype("order");
    assert_eq!(text(&objects.collect().unwrap(), "id"), [Some("a")]);

    let linked = query
        .events()
        .filter(|e| e.links().at_least(2))
        .with_ids(["idle", "a", "b"]);
    assert_eq!(text(&linked.collect().unwrap(), "id"), [Some("a")]);
    assert_batches(&linked, &[1]);
}

#[test]
fn empty_results_still_validate_the_suffix() {
    let ocel = orders();
    for ids in [vec![], vec!["missing", "absent"]] {
        let empty = Query::new(&ocel).objects().with_ids(ids);
        assert_batches(&empty, &[]);
        let invalid = empty.events().with_activity("typo");
        assert!(matches!(
            invalid.collect(),
            Err(QueryError::UnknownActivity(_))
        ));
        assert!(matches!(
            invalid.batches(),
            Err(QueryError::UnknownActivity(_))
        ));
    }
}

#[test]
fn only_a_whole_positive_id_disjunction_can_replace_a_filter() {
    let ocel = orders();
    let objects = Query::new(&ocel).objects();
    let either = objects
        .clone()
        .filter(|o| o.id().eq("i").or(o.id().eq("a")));
    assert_eq!(
        text(&either.collect().unwrap(), "id"),
        [Some("a"), Some("i")]
    );
    let nested = objects
        .clone()
        .filter(|o| o.id().eq("a").and(o.id().eq("b")).or(o.id().eq("i")));
    assert_eq!(text(&nested.collect().unwrap(), "id"), [Some("i")]);
    let negated = objects.clone().filter(|o| !o.id().is_in(["a", "i"]));
    assert_eq!(
        text(&negated.collect().unwrap(), "id"),
        [Some("b"), Some("alone")]
    );
    let mixed = objects.filter(|o| o.id().eq("i").or(o.otype().eq("order")));
    assert_eq!(
        text(&mixed.collect().unwrap(), "id"),
        [Some("a"), Some("b"), Some("i")]
    );
}

#[test]
fn navigation_keeps_encounter_order_and_projection_scope() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let orders = query
        .events()
        .with_activity("ship")
        .objects()
        .with_ids(["a", "b"]);
    assert_eq!(
        text(&orders.collect().unwrap(), "id"),
        [Some("b"), Some("a")]
    );

    let items = query
        .objects()
        .with_ids(["b", "a"])
        .reachable(2, |o| o.targets());
    assert_eq!(text(&items.collect().unwrap(), "id"), [Some("i")]);
    assert_batches(&items, &[1]);
}

#[test]
fn relative_and_bound_ids_are_evaluated_for_each_input() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let linked = query.events().with(|e| e.objects().with_ids(["i", "b"]));
    assert_eq!(
        text(&linked.collect().unwrap(), "id"),
        [Some("p"), Some("b"), Some("a")]
    );

    let start = binding::event("start");
    let matches = query
        .events()
        .bind(start)
        .objects()
        .filter(|o| o.id().eq(start.id()).or(o.id().eq("i")));
    let batch = matches.collect().unwrap();
    assert_eq!(text(&batch, "start.id"), [Some("b"), Some("a"), Some("a")]);
    assert_eq!(text(&batch, "id"), [Some("b"), Some("a"), Some("i")]);
}

#[test]
fn selected_keys_resume_across_batch_boundaries() {
    let mut builder = OCEL::builder();
    for i in 0..4097 {
        builder = builder.object(&i.to_string(), "item");
    }
    let ocel = builder.build().unwrap();
    let objects = Query::new(&ocel).objects();
    let selected = objects
        .clone()
        .with_ids((0..4097).rev().map(|i| i.to_string()));
    assert_eq!(selected.collect().unwrap(), objects.collect().unwrap());
    assert_batches(&selected, &[4096, 1]);
}

#[test]
fn id_lists_use_the_referenced_role_even_when_ids_overlap() {
    let ocel = orders();
    let start = binding::event("start");
    let path = Query::new(&ocel)
        .events()
        .bind(start)
        .objects()
        .filter(|o| start.id().is_in(["a", "p"]).and(!o.id().is_in(["a", "p"])));
    let batch = path.collect().unwrap();
    assert_eq!(text(&batch, "start.id"), [Some("p"), Some("a")]);
    assert_eq!(text(&batch, "id"), [Some("b"), Some("i")]);
    assert_batches(&path, &[2]);

    let events = Query::new(&ocel).objects().events().with_ids(["a", "p"]);
    assert_eq!(
        text(&events.collect().unwrap(), "id"),
        [Some("p"), Some("a")]
    );
}

#[test]
fn mixed_id_lists_preserve_literals_on_both_sides_of_a_binding() {
    let ocel = orders();
    let start = binding::event("start");
    let path = Query::new(&ocel).events().bind(start).objects();
    let mixed = path.clone().filter(|o| {
        o.id()
            .is_in([Scalar::from("i"), start.id(), Scalar::from("b")])
    });
    let explicit = path.filter(|o| o.id().eq("i").or(o.id().eq(start.id())).or(o.id().eq("b")));
    assert_eq!(mixed.collect().unwrap(), explicit.collect().unwrap());

    let missing = binding::object("missing");
    let invalid = Query::new(&ocel).objects().filter(|o| {
        o.id()
            .is_in(["absent", "unknown"])
            .and(missing.id().is_in(["a", "b"]))
    });
    assert!(matches!(invalid.collect(), Err(QueryError::InvalidPlan(_))));
}

#[test]
fn nested_id_lists_keep_boolean_scope_and_validate_every_branch() {
    let ocel = orders();
    let objects = Query::new(&ocel).objects();
    let path = objects.clone().filter(|o| {
        (!(o.id().is_in(["a", "i"]).or(o.otype().eq("item"))))
            .and(!o.id().is_in(["unknown", "absent"]))
    });
    assert_eq!(text(&path.collect().unwrap(), "id"), [Some("b")]);

    let union = objects.clone().filter(|o| {
        o.id()
            .eq("i")
            .or(o.id().is_in(["b", "i"]))
            .or(o.id().is_in(["unknown", "absent"]))
            .or(o.id().is_in(["a", "b"]))
    });
    assert_eq!(
        text(&union.collect().unwrap(), "id"),
        [Some("a"), Some("b"), Some("i")]
    );

    let invalid =
        objects.filter(|o| (!o.id().is_in(["unknown", "absent"])).or(o.otype().eq("typo")));
    assert!(matches!(
        invalid.collect(),
        Err(QueryError::UnknownOType(_))
    ));
}

#[test]
fn relative_counts_and_repeated_steps_reuse_membership_without_losing_matches() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query
        .events()
        .filter(|e| e.objects().with_ids(["i", "a", "a"]).exactly(2));
    assert_eq!(text(&events.collect().unwrap(), "id"), [Some("a")]);

    let path = query.objects().with_id("i").reachable(2, |o| {
        o.sources().filter(|from| !from.id().is_in(["b", "alone"]))
    });
    assert_eq!(text(&path.collect().unwrap(), "id"), [Some("a"), Some("i")]);
    assert_batches(&path, &[2]);
}

#[test]
fn sparse_and_dense_lists_agree_at_word_boundaries_and_in_scan_order() {
    let mut builder = OCEL::builder();
    for i in 0..10_001 {
        builder = builder.object(&i.to_string(), "item");
    }
    let ocel = builder.build().unwrap();
    let positions = [0, 1, 63, 64, 65, 127, 128, 4095, 4096, 10_000];
    for count in [7, 8, 10] {
        let expected = positions[..count]
            .iter()
            .map(i32::to_string)
            .collect::<Vec<_>>();
        let requested = expected.iter().rev().chain(&expected);
        let objects = Query::new(&ocel).objects();
        let root = objects
            .clone()
            .with_ids(requested.clone())
            .collect()
            .unwrap();
        assert!(
            text(&root, "id")
                .into_iter()
                .eq(expected.iter().map(|id| Some(id.as_str())))
        );
        let remaining = objects
            .filter(|o| !o.id().is_in(requested))
            .collect()
            .unwrap();
        let kept = ocel
            .objects()
            .filter(|o| !expected.iter().any(|id| id == o.id()));
        assert!(
            text(&remaining, "id")
                .into_iter()
                .eq(kept.map(|o| Some(o.id())))
        );
    }
}
