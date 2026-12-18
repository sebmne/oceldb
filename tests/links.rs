//! Objects, object types and event–object links.

use oceldb::{BuildError, OCEL, Timestamp};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

/// One order with two items; a shipment links to the order and twice to i1.
fn sample() -> oceldb::OCELBuilder {
    OCEL::builder()
        .object("i1", "item")
        .object("o1", "order")
        .object("i2", "item")
        .otype("truck")
        .event("e2", "ship", t(20))
        .event("e1", "place", t(10))
        .link("e2", "o1", Some("order"))
        .link("e2", "i1", Some("item"))
        .link("e2", "i1", Some("sample"))
        .link("e2", "i2", None)
        .link("e1", "o1", None)
}

#[test]
fn objects_are_grouped_by_type_in_input_order() {
    let ocel = sample().build().unwrap();
    let ids: Vec<_> = ocel.objects().map(|o| o.id()).collect();
    assert_eq!(ids, ["i1", "i2", "o1"]);
    let items: Vec<_> = ocel
        .otype("item")
        .unwrap()
        .objects()
        .map(|o| o.id())
        .collect();
    assert_eq!(items, ["i1", "i2"]);
    assert_eq!(ocel.otype("truck").unwrap().objects().len(), 0);
    let types: Vec<_> = ocel.otypes().map(|t| t.name()).collect();
    assert_eq!(types, ["item", "order", "truck"]);
}

#[test]
fn an_object_reads_its_id_and_type() {
    let ocel = sample().build().unwrap();
    let o = ocel.object("o1").unwrap();
    assert_eq!((o.id(), o.otype().name()), ("o1", "order"));
    assert!(ocel.object("o9").is_none());
}

#[test]
fn an_event_lists_its_links_in_input_order() {
    let ocel = sample().build().unwrap();
    let links: Vec<_> = ocel
        .event("e2")
        .unwrap()
        .links()
        .map(|l| (l.event().id(), l.object().id(), l.qualifier()))
        .collect();
    assert_eq!(
        links,
        [
            ("e2", "o1", Some("order")),
            ("e2", "i1", Some("item")),
            ("e2", "i1", Some("sample")),
            ("e2", "i2", None),
        ]
    );
}

#[test]
fn an_object_lists_its_links_by_event_time() {
    let ocel = sample().build().unwrap();
    let o1: Vec<_> = ocel
        .object("o1")
        .unwrap()
        .links()
        .map(|l| l.event().id())
        .collect();
    assert_eq!(o1, ["e1", "e2"]);
    let i1: Vec<_> = ocel
        .object("i1")
        .unwrap()
        .links()
        .map(|l| l.qualifier())
        .collect();
    assert_eq!(i1, [Some("item"), Some("sample")]);
}

#[test]
fn two_hops_reach_the_co_objects() {
    let ocel = sample().build().unwrap();
    let mut co: Vec<_> = ocel
        .object("i2")
        .unwrap()
        .links()
        .flat_map(|l| l.event().links())
        .map(|l| l.object().id())
        .collect();
    co.sort();
    co.dedup();
    assert_eq!(co, ["i1", "i2", "o1"]);
}

#[test]
fn a_link_to_an_unknown_id_is_rejected() {
    let result = sample().link("e1", "ghost", None).build();
    assert!(matches!(result, Err(BuildError::UnknownId(id)) if id == "ghost"));
    let result = sample().link("e9", "o1", None).build();
    assert!(matches!(result, Err(BuildError::UnknownId(id)) if id == "e9"));
}

#[test]
fn a_duplicate_object_id_is_rejected() {
    let result = sample().object("o1", "order").build();
    assert!(matches!(result, Err(BuildError::DuplicateId(id)) if id == "o1"));
}

#[test]
fn an_event_and_an_object_may_share_an_id() {
    let ocel = OCEL::builder()
        .event("x", "a", t(1))
        .object("x", "b")
        .link("x", "x", None)
        .build()
        .unwrap();
    assert_eq!(
        ocel.event("x")
            .unwrap()
            .links()
            .next()
            .unwrap()
            .object()
            .id(),
        "x"
    );
}

#[test]
fn links_survive_writing_and_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    sample().write(&path).unwrap();
    let ocel = OCEL::open(&path).unwrap();
    let i1: Vec<_> = ocel
        .object("i1")
        .unwrap()
        .links()
        .map(|l| l.qualifier())
        .collect();
    assert_eq!(i1, [Some("item"), Some("sample")]);
}

#[test]
fn both_endpoints_agree_from_either_side() {
    let ocel = sample().build().unwrap();
    for o in ocel.objects() {
        for l in o.links() {
            assert_eq!(l.object().id(), o.id());
            assert!(
                l.event()
                    .links()
                    .any(|m| m.object().id() == o.id() && m.qualifier() == l.qualifier())
            );
        }
    }
    let e2: Vec<_> = ocel
        .event("e2")
        .unwrap()
        .links()
        .map(|l| l.object().id())
        .collect();
    assert_eq!(e2, ["o1", "i1", "i1", "i2"]);
}

/// o1 contains i1 and i2, i1 is a sample of o1, and i2 points to itself.
fn related() -> oceldb::OCELBuilder {
    sample()
        .relation("o1", "i1", Some("contains"))
        .relation("i1", "o1", Some("sample of"))
        .relation("o1", "i2", Some("contains"))
        .relation("i2", "i2", None)
}

#[test]
fn an_object_lists_its_outgoing_relations_in_input_order() {
    use oceldb::Direction::Outgoing;
    let ocel = related().build().unwrap();
    let out: Vec<_> = ocel
        .object("o1")
        .unwrap()
        .relations(Outgoing)
        .map(|r| (r.source().id(), r.target().id(), r.qualifier()))
        .collect();
    assert_eq!(
        out,
        [
            ("o1", "i1", Some("contains")),
            ("o1", "i2", Some("contains"))
        ]
    );
}

#[test]
fn an_object_lists_its_incoming_relations() {
    use oceldb::Direction::Incoming;
    let ocel = related().build().unwrap();
    let into: Vec<_> = ocel
        .object("i2")
        .unwrap()
        .relations(Incoming)
        .map(|r| (r.source().id(), r.target().id(), r.qualifier()))
        .collect();
    // Sources sorted by object position: i2 (an item) before o1 (an order).
    assert_eq!(into, [("i2", "i2", None), ("o1", "i2", Some("contains"))]);
    let into: Vec<_> = ocel
        .object("o1")
        .unwrap()
        .relations(Incoming)
        .map(|r| r.source().id())
        .collect();
    assert_eq!(into, ["i1"]);
}

#[test]
fn both_directions_see_the_same_relations() {
    use oceldb::Direction::{Incoming, Outgoing};
    let ocel = related().build().unwrap();
    let mut out: Vec<_> = ocel
        .objects()
        .flat_map(|o| o.relations(Outgoing))
        .map(|r| (r.source().id(), r.target().id(), r.qualifier()))
        .collect();
    let mut into: Vec<_> = ocel
        .objects()
        .flat_map(|o| o.relations(Incoming))
        .map(|r| (r.source().id(), r.target().id(), r.qualifier()))
        .collect();
    out.sort();
    into.sort();
    assert_eq!(out, into);
    assert_eq!(out.len(), 4);
}

#[test]
fn a_relation_to_an_unknown_object_is_rejected() {
    let result = related().relation("o1", "ghost", None).build();
    assert!(matches!(result, Err(BuildError::UnknownId(id)) if id == "ghost"));
}

#[test]
fn relations_survive_writing_and_reopening() {
    use oceldb::Direction::Incoming;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    related().write(&path).unwrap();
    let ocel = OCEL::open(&path).unwrap();
    let into: Vec<_> = ocel
        .object("o1")
        .unwrap()
        .relations(Incoming)
        .map(|r| r.qualifier())
        .collect();
    assert_eq!(into, [Some("sample of")]);
}
