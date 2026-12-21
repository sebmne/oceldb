//! Retained roles, their visibility in predicates and their Arrow columns.

use arrow_array::{LargeStringArray, RecordBatch};
use oceldb::query::{Traversal, binding, field};
use oceldb::{
    DataType, Direction::Outgoing, EffectiveTime, OCEL, Query, QueryError, Timestamp, Value,
};

fn time(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

fn orders() -> OCEL {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .object_field("order", "status", DataType::String)
        .object("a", "order")
        .object("b", "order")
        .object("i", "item")
        .object("j", "item")
        .relation("a", "i", Some("contains"))
        .relation("a", "i", Some("contains"))
        .relation("a", "j", None)
        .relation("b", "i", Some("contains"))
        .event("p", "pay", time(5))
        .event_value("p", "amount", Value::Float(10.0))
        .event("s", "ship", time(12))
        .event("early", "ship", time(4))
        .link("p", "a", None)
        .link("p", "b", None)
        .link("s", "i", Some("contains"))
        .link("s", "i", Some("contains"))
        .link("s", "j", None)
        .link("early", "i", None)
        .object_value("a", "status", EffectiveTime::Initial, Value::String("open"))
        .object_value("a", "status", time(8), Value::String("paid"))
        .object_value("b", "status", time(14), Value::String("paid"))
        .build()
        .unwrap()
}

fn text<'a>(batch: &'a RecordBatch, name: &str) -> Vec<Option<&'a str>> {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn filters_read_retained_records_including_inside_exists() {
    let ocel = orders();
    let payment = binding::event("payment");
    let order = binding::object("order");
    let result = Query::new(&ocel)
        .events()
        .filter(|e| e.activity().eq("pay"))
        .bind(payment)
        .links()
        .objects()
        .bind(order)
        .relations(Outgoing)
        .targets()
        .links()
        .events()
        .filter(|e| e.activity().eq("ship").and(e.time().gt(payment.time())))
        .filter(|_| payment.value(field::float("amount")).gt(5.0))
        .filter(|_| order.value_at("status", payment.time()).eq("open"))
        .filter(|e| order.value_at("status", e.time()).eq("paid"))
        .filter(|e| {
            e.links()
                .objects()
                .relations(oceldb::Direction::Incoming)
                .sources()
                .filter(|o| o.id().eq(order.id()))
                .exists()
        })
        .bind("shipment")
        .collect()
        .unwrap();
    let schema = result.schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        [
            "payment.id",
            "payment.activity",
            "payment.time",
            "order.id",
            "order.otype",
            "shipment.id",
            "shipment.activity",
            "shipment.time"
        ]
    );
    assert_eq!(text(&result, "payment.id"), [Some("p")]);
    assert_eq!(text(&result, "order.id"), [Some("a")]);
    assert_eq!(text(&result, "shipment.id"), [Some("s")]);
}

#[test]
fn a_unique_endpoint_id_can_have_multiple_retained_prefixes() {
    let ocel = orders();
    let orders = Query::new(&ocel)
        .objects()
        .filter(|o| o.otype().eq("order"));
    let items = orders.bind("order").relations(Outgoing).targets();
    let pairs = items.clone().links().events().filter(|e| e.id().eq("s"));
    let result = pairs.collect().unwrap();
    assert_eq!(text(&result, "order.id"), [Some("a"), Some("b")]);
    assert_eq!(text(&result, "id"), [Some("s"), Some("s")]);
    let triples = items
        .bind("item")
        .links()
        .events()
        .filter(|e| e.id().eq("s"))
        .collect()
        .unwrap();
    assert_eq!(
        text(&triples, "order.id"),
        [Some("a"), Some("a"), Some("b")]
    );
    assert_eq!(text(&triples, "item.id"), [Some("i"), Some("j"), Some("i")]);
}

#[test]
fn bound_edges_keep_occurrence_identity_even_with_identical_columns() {
    let ocel = orders();
    let relation = binding::relation("relation");
    let link = binding::link("link");
    let path = Query::new(&ocel)
        .objects()
        .filter(|o| o.id().eq("a"))
        .relations(Outgoing)
        .bind(relation)
        .targets()
        .links()
        .bind(link)
        .events()
        .filter(|e| e.id().eq("s"));
    // Two equal relations times two equal links, plus the path through j.
    let all = path.clone().collect().unwrap();
    assert_eq!(all.num_rows(), 5);
    assert!(
        all.schema()
            .field_with_name("link.qualifier")
            .unwrap()
            .is_nullable()
    );
    let matching = path
        .clone()
        .filter(|_| link.qualifier().eq(relation.qualifier()))
        .collect()
        .unwrap();
    assert_eq!(matching.num_rows(), 4);
    let missing = path
        .filter(|_| {
            relation
                .qualifier()
                .is_null()
                .and(link.qualifier().is_null())
        })
        .collect()
        .unwrap();
    assert_eq!(text(&missing, "relation.target"), [Some("j")]);
    assert_eq!(text(&missing, "link.qualifier"), [None]);
}

#[test]
fn a_binding_after_an_id_lookup_keeps_the_schema_even_when_empty() {
    let ocel = orders();
    let base = Query::new(&ocel).objects().relations(Outgoing).targets();
    let path = |id: &str| base.clone().filter(|o| o.id().eq(id)).bind("item");
    let one = path("i").collect().unwrap();
    assert_eq!(text(&one, "item.id"), [Some("i")]);
    let empty = path("missing");
    assert_eq!(empty.collect().unwrap().schema(), one.schema());
    assert!(empty.batches().unwrap().next().is_none());
}

fn invalid<S>(path: Traversal<'_, S>) {
    assert!(matches!(path.collect(), Err(QueryError::InvalidPlan(_))));
    assert!(matches!(path.batches(), Err(QueryError::InvalidPlan(_))));
}

#[test]
fn names_are_owned_unique_typed_and_visible_only_after_binding() {
    let ocel = orders();
    let query = Query::new(&ocel);
    let events = query.events().filter(|e| e.id().eq("missing"));
    let payment = binding::event("payment");
    invalid(events.clone().bind(""));
    invalid(events.clone().bind("p.id"));
    invalid(events.clone().bind("p").bind("q"));
    invalid(events.clone().bind("p").links().bind("p"));
    invalid(
        events
            .clone()
            .filter(|e| e.time().gt(payment.time()))
            .bind(payment),
    );
    invalid(
        events
            .clone()
            .bind("p")
            .links()
            .objects()
            .bind("payment")
            .filter(|o| o.value_at("status", payment.time()).eq("paid")),
    );
    invalid(events.filter(|e| e.links().filter(|_| payment.id().eq("p")).exists()));
    let path = {
        let name = String::from("payment");
        query
            .events()
            .bind(name.as_str())
            .filter(|_| payment.id().eq("p"))
    };
    assert_eq!(text(&path.collect().unwrap(), "payment.id"), [Some("p")]);
}

#[test]
fn streaming_resets_membership_at_the_next_binding_even_mid_batch() {
    let mut builder = OCEL::builder().object("a", "order").object("b", "order");
    for i in 0..4097 {
        let id = i.to_string();
        builder = builder
            .object(&id, "item")
            .relation("a", &id, None)
            .relation("b", &id, None);
    }
    let ocel = builder.relation("a", "0", None).build().unwrap();
    let path = Query::new(&ocel)
        .objects()
        .filter(|o| o.otype().eq("order"))
        .bind("order")
        .relations(Outgoing)
        .targets()
        .bind("item");
    let expected = path.collect().unwrap();
    assert_eq!(expected.num_rows(), 8194);
    let mut batches = path.batches().unwrap();
    for (offset, len) in [(0, 4096), (4096, 4096), (8192, 2)] {
        assert_eq!(
            batches.next().unwrap().unwrap(),
            expected.slice(offset, len)
        );
    }
    assert!(batches.next().is_none());
    assert_eq!(
        text(&expected.slice(4096, 2), "order.id"),
        [Some("a"), Some("b")]
    );
}

#[test]
fn an_id_filter_on_a_retained_role_after_another_step_keeps_its_witness() {
    // Both orders share a payment. Testing "a" must not consume the
    // payment before the filter selects "b" on a subsequent link step.
    let ocel = orders();
    let order = binding::object("order");
    let base = Query::new(&ocel)
        .events()
        .filter(|e| e.activity().eq("pay"))
        .links()
        .objects();
    let expected = base
        .clone()
        .filter(|o| o.id().eq("b"))
        .bind(order)
        .links()
        .collect()
        .unwrap();
    let after = base.clone().bind(order).filter(|o| o.id().eq("b")).links();
    let later = base.bind(order).links().filter(|_| order.id().eq("b"));
    assert_eq!(expected.num_rows(), 1);
    assert_eq!(after.collect().unwrap(), expected);
    assert_eq!(later.collect().unwrap(), expected);
}

#[test]
fn dynamic_names_and_typed_handles_give_the_same_output() {
    let ocel = orders();
    let base = Query::new(&ocel).events();
    let name = String::from("step");
    let borrowed = base.clone().bind(&name);
    let owned = base.clone().bind(name);
    let expected = base.bind(binding::event("step")).collect().unwrap();
    assert_eq!(borrowed.collect().unwrap(), expected);
    assert_eq!(owned.collect().unwrap(), expected);
}

#[test]
fn a_batch_stream_can_move_to_a_scoped_worker() {
    let ocel = orders();
    let path = Query::new(&ocel).events().bind("event").links();
    let mut stream = path.batches().unwrap();
    let batch = std::thread::scope(|scope| {
        scope
            .spawn(move || stream.next().unwrap().unwrap())
            .join()
            .unwrap()
    });
    assert_eq!(batch, path.collect().unwrap());
}

fn ids(batch: &RecordBatch, column: &str) -> Vec<u32> {
    assert!(
        !batch
            .schema()
            .field_with_name(column)
            .unwrap()
            .is_nullable()
    );
    batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::UInt32Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn optional_ids_preserve_parallel_edges_through_navigation_and_streaming() {
    let ocel = orders();
    let path = Query::new(&ocel)
        .objects()
        .filter(|o| o.id().eq("a"))
        .relations(Outgoing)
        .filter(|r| r.qualifier().eq("contains"))
        .bind("r")
        .targets()
        .links()
        .filter(|l| l.qualifier().eq("contains"));
    let plain = path.clone().collect().unwrap();
    assert_eq!(plain.num_columns(), 6);
    let with_ids = path.with_occurrence_ids();
    let batch = with_ids.collect().unwrap();
    assert_eq!(batch.num_columns(), 8);
    assert_eq!(batch.num_rows(), 4);
    let relations = ids(&batch, "r.occurrence_id");
    let links = ids(&batch, "occurrence_id");
    assert_ne!(relations[0], relations[2]);
    assert_ne!(links[0], links[1]);
    assert_eq!(
        relations,
        [relations[0], relations[0], relations[2], relations[2]]
    );
    assert_eq!(links, [links[0], links[1], links[0], links[1]]);
    assert_eq!(with_ids.batches().unwrap().next().unwrap().unwrap(), batch);
    let empty = with_ids
        .filter(|l| l.qualifier().is_null())
        .collect()
        .unwrap();
    assert_eq!(empty.schema(), batch.schema());
    assert_eq!(empty.num_rows(), 0);
}

#[test]
fn occurrence_ids_are_independent_of_direction_and_output_order() {
    let ocel = orders();
    let q = Query::new(&ocel);
    // Compare the endpoints for each ID. Comparing ID sets alone would
    // also pass if the ID were just the row number in the output.
    fn occurrences<'a>(
        batch: &'a RecordBatch,
        from: &str,
        to: &str,
    ) -> Vec<(u32, &'a str, &'a str)> {
        let mut rows: Vec<_> = ids(batch, "occurrence_id")
            .into_iter()
            .zip(text(batch, from))
            .zip(text(batch, to))
            .map(|((id, a), b)| (id, a.unwrap(), b.unwrap()))
            .collect();
        rows.sort_unstable();
        rows
    }
    let objects = q.objects().with_occurrence_ids();
    let by_event = q.events().links().with_occurrence_ids().collect().unwrap();
    let by_object = objects.clone().links().collect().unwrap();
    assert_eq!(
        occurrences(&by_event, "event", "object"),
        occurrences(&by_object, "event", "object")
    );
    let outgoing = objects.clone().relations(Outgoing).collect().unwrap();
    let incoming = objects
        .relations(oceldb::Direction::Incoming)
        .collect()
        .unwrap();
    assert_eq!(
        occurrences(&outgoing, "source", "target"),
        occurrences(&incoming, "source", "target")
    );
    let events = q.events().collect().unwrap();
    assert_eq!(q.events().with_occurrence_ids().collect().unwrap(), events);
}
