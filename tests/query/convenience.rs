//! Shortcuts follow the same paths and predicates as the explicit forms.

use std::ops::Bound::{Excluded, Included};

use oceldb::query::binding;
use oceldb::{Direction, Query, QueryError};

use super::{assert_batches, orders, text, time};

#[test]
fn endpoint_shortcuts_preserve_bindings_and_encounter_order() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query.events().bind("start");
    let short = events.clone().objects().targets().sources().events();
    let explicit = events
        .links()
        .objects()
        .relations(Direction::Outgoing)
        .targets()
        .relations(Direction::Incoming)
        .sources()
        .links()
        .events();
    let result = short.collect().unwrap();
    assert_eq!(result, explicit.collect().unwrap());
    // Each of the three linked events can reach all three through the shared item.
    assert_eq!(result.num_rows(), 9);
    assert_batches(&short, &[9]);
}

#[test]
fn qualified_link_shortcuts_filter_before_projecting() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let short = query
        .events()
        .with_activity(String::from("ship"))
        .objects_via("main")
        .with_otype("order")
        .bind("order")
        .events_via("main");
    let explicit = query
        .events()
        .filter(|e| e.activity().eq("ship"))
        .links()
        .filter(|l| l.qualifier().eq("main"))
        .objects()
        .filter(|o| o.otype().eq("order"))
        .bind("order")
        .links()
        .filter(|l| l.qualifier().eq("main"))
        .events();
    let result = short.collect().unwrap();
    assert_eq!(result, explicit.collect().unwrap());
    assert_eq!(text(&result, "id"), [Some("b"), Some("a")]);

    let empty_qualifier = query.events().objects_via("").collect().unwrap();
    assert_eq!(text(&empty_qualifier, "id"), [Some("i")]);
}

#[test]
fn qualified_relations_keep_their_direction_and_bound_occurrences() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let item = query.objects().with_id("i");
    let short = item
        .clone()
        .sources_via("contains")
        .bind("order")
        .targets_via("contains");
    let explicit = item
        .relations(Direction::Incoming)
        .filter(|r| r.qualifier().eq("contains"))
        .sources()
        .bind("order")
        .relations(Direction::Outgoing)
        .filter(|r| r.qualifier().eq("contains"))
        .targets();
    let result = short.collect().unwrap();
    assert_eq!(result, explicit.collect().unwrap());
    assert_eq!(text(&result, "order.id"), [Some("a")]);
    assert_eq!(text(&result, "id"), [Some("i")]);

    let edges = query
        .objects()
        .relations(Direction::Outgoing)
        .with_qualifier("contains")
        .bind("edge")
        .targets()
        .with_occurrence_ids();
    assert_eq!(edges.collect().unwrap().num_rows(), 2);
}

#[test]
fn relative_shortcuts_keep_the_same_witness_and_outer_scope() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let result = query
        .events()
        .filter(|e| {
            e.objects_via("main")
                .with_otype("order")
                .targets_via("contains")
                .with_id("i")
                .events_via("")
                .with_activity("ship")
                .filter(|ship| ship.id().eq(e.id()))
                .exists()
        })
        .collect()
        .unwrap();
    assert_eq!(text(&result, "id"), [Some("a")]);
}

#[test]
fn shortcuts_validate_declarations_even_on_empty_paths() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let empty = query.events().objects_via("unknown");
    assert_eq!(empty.collect().unwrap().num_rows(), 0);
    assert!(matches!(
        query.events().with_id("missing").objects().with_otype("unknown").batches(),
        Err(QueryError::UnknownOType(name)) if name == "unknown"
    ));
    let invalid = query
        .objects()
        .filter(|o| o.events().with_activity("unknown").exists());
    assert!(matches!(
        invalid.collect(),
        Err(QueryError::UnknownActivity(name)) if name == "unknown"
    ));
}

#[test]
fn time_windows_follow_rust_range_bounds_including_ties() {
    let ocel = orders();
    let events = Query::new(&ocel).events();
    let start = time(-1);
    let end = time(10);
    for (window, expected) in [
        (events.clone().during(..), 4),
        (events.clone().during(..start), 0),
        (events.clone().during(..=start), 2),
        (events.clone().during(start..end), 2),
        (events.clone().during(start..=end), 3),
        (events.clone().during((Excluded(start), Included(end))), 1),
        (events.clone().during(end..), 2),
        (events.clone().during(end..start), 0),
        (events.clone().during(end..end), 0),
        (events.clone().before(start), 0),
        (events.clone().after(start), 2),
        (events.clone().during(time(i64::MIN)..=time(i64::MAX)), 4),
    ] {
        assert_eq!(window.collect().unwrap().num_rows(), expected);
    }
}

#[test]
fn time_comparisons_can_read_a_retained_event_or_an_outer_variable() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let payment = binding::event("payment");
    let shipments = query
        .events()
        .with_activity("pay")
        .bind(payment)
        .objects()
        .events()
        .with_activity("ship")
        .after(payment.time());
    let result = shipments.collect().unwrap();
    // Shipment b ties with the payment.
    assert_eq!(text(&result, "id"), [Some("a")]);
    let paid = query.events().with_activity("ship").with(|ship| {
        ship.objects()
            .events()
            .with_activity("pay")
            .before(ship.time())
    });
    assert_eq!(text(&paid.collect().unwrap(), "id"), [Some("a")]);
    assert!(matches!(
        query.events().before(payment.time()).collect(),
        Err(QueryError::InvalidPlan(_))
    ));
}

#[test]
fn lists_preserve_order_and_multiplicity_and_check_every_declaration() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let links = query
        .events()
        .with_activities(["ship", "pay", "ship"])
        .with_ids(["a", "missing", "p"])
        .links()
        .with_qualifiers(["", "main", "main"]);
    let batch = links.collect().unwrap();
    assert_eq!(text(&batch, "object"), [Some("a"), Some("a"), Some("i")]);
    assert_batches(&links, &[3]);
    let objects = links
        .objects()
        .with_otypes(["item", "order"])
        .with_ids(["i"]);
    assert_eq!(text(&objects.collect().unwrap(), "id"), [Some("i")]);
    assert!(matches!(
        query.events().with_activities(["ship", "typo"]).collect(),
        Err(QueryError::UnknownActivity(name)) if name == "typo"
    ));
    assert!(matches!(
        query.objects().with_otypes(["order", "typo"]).batches(),
        Err(QueryError::UnknownOType(name)) if name == "typo"
    ));
}

#[test]
fn missing_qualifiers_differ_from_empty_strings_and_empty_lists() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let links = query.events().links();
    let missing = links
        .clone()
        .without_qualifier()
        .events()
        .collect()
        .unwrap();
    assert_eq!(text(&missing, "id"), [Some("p")]);
    let present = links.clone().filter(|l| l.qualifier().is_not_null());
    assert_eq!(present.collect().unwrap().num_rows(), 4);
    let none = links.clone().with_qualifiers(Vec::<String>::new());
    assert_batches(&none, &[]);
    let all = links.filter(|l| !l.qualifier().is_in(std::iter::empty::<&str>()));
    assert_batches(&all, &[6]);
    let incoming = query.objects().relations(Direction::Incoming);
    let missing = incoming
        .clone()
        .without_qualifier()
        .sources()
        .collect()
        .unwrap();
    assert_eq!(text(&missing, "id"), [Some("b")]);
    assert_batches(&incoming.with_qualifiers(["self", "missing"]), &[1]);
}

#[test]
fn nested_with_and_without_keep_the_outer_role() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let paid = query
        .objects()
        .with_otype("order")
        .with(|order| {
            order
                .events()
                .with_activity("pay")
                .with(|pay| pay.objects().with_otype("order"))
                .without(|pay| pay.objects().events().after(pay.time()).during(..time(10)))
        })
        .without(|order| order.events().with_activity("ship").after(time(-1)));
    assert_eq!(text(&paid.collect().unwrap(), "id"), [Some("b")]);
}

#[test]
fn identity_filters_compare_typed_bindings_on_main_and_relative_paths() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let order = binding::object("order");
    let payment = binding::event("payment");
    let related = query
        .objects()
        .with_id("a")
        .bind(order)
        .events()
        .with_activity("pay")
        .bind(payment)
        .objects();
    let other = related.clone().excluding(order);
    let same = related.matching(order);
    assert_eq!(text(&other.collect().unwrap(), "id"), [Some("b")]);
    assert_eq!(text(&same.collect().unwrap(), "id"), [Some("a")]);
    let ship = other
        .events()
        .excluding(payment)
        .with(|e| e.objects().excluding(order).events().matching(payment));
    assert_eq!(text(&ship.collect().unwrap(), "id"), [Some("b")]);
    let pay = same
        .events()
        .matching(payment)
        .with(|e| e.objects().matching(order));
    assert_eq!(text(&pay.collect().unwrap(), "id"), [Some("p")]);
    assert!(matches!(
        query.objects().matching(order).collect(),
        Err(QueryError::InvalidPlan(_))
    ));
}
