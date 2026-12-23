//! Materialized restrictions through the public Filter API.

use oceldb::{
    DataType, Direction, EffectiveTime, Filter, FilterError, OCEL, Query, QueryError, Timestamp,
    Value,
};

fn shipments() -> OCEL {
    let t = Timestamp::from_unix_micros;
    OCEL::builder()
        .object("i", "item")
        .object("j", "item")
        .object("o", "order")
        .event("p", "pay", t(1))
        .event("s", "ship", t(2))
        .event("idle", "ship", t(2))
        .link("p", "o", None)
        .link("s", "o", Some("order"))
        .link("s", "i", None)
        .link("s", "i", Some(""))
        .link("s", "i", None)
        .relation("o", "i", Some("contains"))
        .relation("o", "j", None)
        .relation("o", "i", Some("contains"))
        .relation("j", "i", None)
        .relation("i", "i", Some(""))
        .build()
        .unwrap()
}

#[test]
fn id_lists_select_both_sorts_without_duplicating_occurrences() {
    let ocel = shipments();
    let result = Filter::new(&ocel)
        .keep(|q| q.events().with_ids(["s", "p", "s", "absent"]))
        .keep(|q| q.objects().with_ids(["o", "i", "o", "absent"]))
        .build()
        .unwrap();

    assert_eq!(
        result.events().map(|e| e.id()).collect::<Vec<_>>(),
        ["p", "s"]
    );
    assert_eq!(
        result.objects().map(|o| o.id()).collect::<Vec<_>>(),
        ["i", "o"]
    );
    assert_eq!(result.event("s").unwrap().links().len(), 4);
    assert_eq!(
        result
            .object("o")
            .unwrap()
            .relations(Direction::Outgoing)
            .count(),
        2
    );
}

#[test]
fn clauses_share_the_original_graph_and_intersect_by_sort() {
    let ocel = shipments();
    let result = Filter::new(&ocel)
        .keep(|q| q.objects().with_otype("item"))
        .keep(|q| q.events().filter(|e| e.objects().at_least(2)))
        .keep(|q| q.events().with_activity("ship").objects())
        .build()
        .unwrap();

    assert_eq!(result.objects().map(|o| o.id()).collect::<Vec<_>>(), ["i"]);
    assert_eq!(result.events().map(|e| e.id()).collect::<Vec<_>>(), ["s"]);
    let shipment = result.event("s").unwrap();
    assert_eq!(shipment.index(), 0);
    assert_eq!(
        shipment.links().map(|l| l.qualifier()).collect::<Vec<_>>(),
        [None, Some(""), None]
    );
    assert!(result.object("o").is_none());
    assert_eq!(ocel.event("s").unwrap().links().len(), 4);

    let after = Filter::new(&result)
        .keep(|q| q.events().filter(|e| e.objects().at_least(2)))
        .build()
        .unwrap();
    assert_eq!(after.events().len(), 0);
    assert_eq!(after.object("i").unwrap().links().len(), 0);
}

#[test]
fn object_selection_keeps_all_events_and_edges_between_surviving_endpoints() {
    let ocel = shipments();
    let result = Filter::new(&ocel)
        .keep(|q| q.events().with_activity("ship").objects())
        .build()
        .unwrap();

    assert_eq!(
        result.events().map(|e| e.id()).collect::<Vec<_>>(),
        ["p", "s", "idle"]
    );
    assert_eq!(
        result.objects().map(|o| o.id()).collect::<Vec<_>>(),
        ["i", "o"]
    );
    let order = result.object("o").unwrap();
    assert_eq!(
        order.links().map(|l| l.event().id()).collect::<Vec<_>>(),
        ["p", "s"]
    );
    assert_eq!(order.relations(Direction::Outgoing).count(), 2);
    let incoming = result.object("i").unwrap().relations(Direction::Incoming);
    assert_eq!(
        incoming
            .map(|r| (r.source().id(), r.qualifier()))
            .collect::<Vec<_>>(),
        [
            ("i", Some("")),
            ("o", Some("contains")),
            ("o", Some("contains"))
        ]
    );
}

#[test]
fn an_empty_object_mask_still_allows_events_selected_through_objects() {
    let ocel = shipments();
    let result = Filter::new(&ocel)
        .keep(|q| q.objects().with_id("absent"))
        .keep(|q| q.objects().bind("start").events().objects())
        .keep(|q| q.objects().with_id("i").events())
        .build()
        .unwrap();

    assert_eq!(result.objects().len(), 0);
    assert_eq!(result.events().map(|e| e.id()).collect::<Vec<_>>(), ["s"]);
    assert_eq!(result.event("s").unwrap().links().len(), 0);
}

#[test]
fn empty_event_selection_keeps_declarations_objects_and_relations() {
    let ocel = shipments();
    let result = Filter::new(&ocel)
        .keep(|q| q.events().with_activity("ship"))
        .keep(|q| q.events().with_activity("pay"))
        .build()
        .unwrap();

    assert_eq!(result.events().len(), 0);
    assert_eq!(result.activity("ship").unwrap().events().len(), 0);
    assert_eq!(result.objects().len(), 3);
    assert_eq!(
        result
            .object("o")
            .unwrap()
            .relations(Direction::Outgoing)
            .len(),
        3
    );
}

#[test]
fn values_follow_their_owners_even_when_ranks_change() {
    let t = Timestamp::from_unix_micros;
    let ocel = OCEL::builder()
        .event_field("ship", "amount", DataType::Integer)
        .event_field("ship", "note", DataType::String)
        .object_field("item", "state", DataType::String)
        .object_field("unused", "state", DataType::Integer)
        .activity("empty")
        .event("first", "ship", t(1))
        .event("x", "ship", t(2))
        .event_value("x", "amount", Value::Integer(0))
        .object("first", "item")
        .object("x", "item")
        .object_value("x", "state", EffectiveTime::Initial, Value::String("new"))
        .object_value("x", "state", t(4), Value::String("sent"))
        .object_value("x", "state", t(4), Value::String("done"))
        .build()
        .unwrap();

    let result = Filter::new(&ocel)
        .keep(|q| q.events().with_id("x"))
        .keep(|q| q.objects().with_id("x"))
        .build()
        .unwrap();
    drop(ocel);

    let event = result.event("x").unwrap();
    assert_eq!(event.value("amount").unwrap(), Some(Value::Integer(0)));
    assert_eq!(event.value("note").unwrap(), None);
    assert_eq!(result.activity("empty").unwrap().events().len(), 0);
    assert_eq!(
        result
            .otype("unused")
            .unwrap()
            .field("state")
            .unwrap()
            .data_type(),
        DataType::Integer
    );
    let object = result.object("x").unwrap();
    assert_eq!(
        object.history("state").unwrap().collect::<Vec<_>>(),
        [
            (EffectiveTime::Initial, Value::String("new")),
            (EffectiveTime::At(t(4)), Value::String("sent")),
            (EffectiveTime::At(t(4)), Value::String("done")),
        ]
    );
}

#[test]
fn an_unrestricted_copy_has_its_own_identity() {
    let ocel = shipments();
    let copy = Filter::new(&ocel).build().unwrap();
    assert_ne!(copy.event("s").unwrap(), ocel.event("s").unwrap());
    assert_eq!(copy.event("s").unwrap().links().len(), 4);
    let mixed = Filter::new(&copy).keep(|_| Query::new(&ocel).objects());
    assert!(matches!(
        mixed.build(),
        Err(FilterError::Query(QueryError::InvalidPlan(_)))
    ));
}

#[test]
fn an_empty_selection_does_not_hide_the_first_query_error() {
    let ocel = shipments();
    let filter = Filter::new(&ocel)
        .keep(|q| q.events().with_id("absent"))
        .keep(|q| q.events().with_activity("unknown"))
        .keep(|q| q.objects().with_otype("other"));
    assert!(
        matches!(filter.build(), Err(FilterError::Query(QueryError::UnknownActivity(name))) if name == "unknown")
    );
}
