//! Attribute filters over heterogeneous declarations and object histories.

use arrow_array::LargeStringArray;
use oceldb::query::{Traversal, field};
use oceldb::{DataType, EffectiveTime, OCEL, Query, QueryError, Timestamp, Value};

fn time(t: i64) -> Timestamp {
    Timestamp::from_unix_micros(t)
}

fn assert_ids<S>(path: Traversal<'_, S>, expected: &[&str]) {
    let batch = path.collect().unwrap();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .unwrap();
    assert_eq!(ids.iter().map(Option::unwrap).collect::<Vec<_>>(), expected);
}

fn payments() -> OCEL {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .event_field("refund", "amount", DataType::Float)
        .event_field("adjust", "amount", DataType::Integer)
        .event_field("pay", "currency", DataType::String)
        .event_field("refund", "currency", DataType::String)
        .event("p", "pay", time(0))
        .event("r", "refund", time(1))
        .event("a", "adjust", time(2))
        .event("s", "ship", time(3))
        .event("unset", "pay", time(4))
        .event_value("p", "amount", Value::Float(101.0))
        .event_value("r", "amount", Value::Float(125.0))
        .event_value("a", "amount", Value::Integer(120))
        .event_value("p", "currency", Value::String("EUR"))
        .event_value("r", "currency", Value::String(""))
        .build()
        .unwrap()
}

#[test]
fn membership_and_presence_preserve_attribute_scope_and_nulls() {
    let ocel = payments();
    let events = Query::new(&ocel).events();
    assert_ids(
        events
            .clone()
            .filter(|e| e.value("currency").is_in(["EUR", "USD"])),
        &["p"],
    );
    assert_ids(
        events
            .clone()
            .filter(|e| !e.value("currency").is_in(["EUR"])),
        &["r"],
    );
    assert_ids(
        events
            .clone()
            .filter(|e| e.value(field::float("amount")).is_in([125.0, 101.0])),
        &["p", "r"],
    );
    assert_ids(
        events
            .clone()
            .filter(|e| e.value::<String>("currency").is_not_null()),
        &["p", "r"],
    );
    // The empty disjunction is false even for unset and undeclared values.
    assert_ids(
        events
            .clone()
            .filter(|e| !e.value("currency").is_in(Vec::<String>::new())),
        &["p", "r", "a", "s", "unset"],
    );
    let invalid = events.filter(|e| e.value("missing").is_in(Vec::<i64>::new()));
    assert!(matches!(invalid.collect(), Err(QueryError::UnknownField(name)) if name == "missing"));
}

#[test]
fn bare_names_are_checked_before_scan_and_independently_of_inference() {
    let ocel = payments();
    let events = Query::new(&ocel).events();
    for path in [
        events.clone().filter(|e| e.value("amount").gt(100)),
        events.clone().filter(|e| e.value("amount").gt(100.0)),
        events
            .clone()
            .filter(|e| e.activity().eq("pay"))
            .filter(|e| e.value::<f64>("amount").gt(100.0)),
        events
            .filter(|e| e.value("amount").gt(100.0))
            .filter(|e| e.id().eq("absent")),
    ] {
        assert!(
            matches!(path.collect(), Err(QueryError::AmbiguousField(name)) if name == "amount")
        );
        assert!(
            matches!(path.batches(), Err(QueryError::AmbiguousField(name)) if name == "amount")
        );
    }
}

#[test]
fn explicit_types_select_declarations_without_converting_values() {
    let ocel = payments();
    let events = Query::new(&ocel).events();
    assert_ids(
        events
            .clone()
            .filter(|e| e.value(field::float("amount")).gt(100.0)),
        &["p", "r"],
    );
    assert_ids(
        events
            .clone()
            .filter(|e| e.value(field::integer("amount")).ge(120)),
        &["a"],
    );
    assert_ids(
        events
            .clone()
            .filter(|e| e.value(field::float("amount")).is_null()),
        &["unset"],
    );
    assert_ids(
        events
            .clone()
            .filter(|e| !e.value(field::float("amount")).is_null()),
        &["p", "r"],
    );
    assert_ids(
        events.filter(|e| !e.value(field::float("amount")).eq(101.0)),
        &["r"],
    );
}

#[test]
fn an_unset_field_is_distinct_from_an_undeclared_field_and_empty_text() {
    let ocel = payments();
    let events = Query::new(&ocel).events();
    let path = {
        let name = String::from("currency");
        events.clone().filter(|e| e.value(&name).eq(""))
    };
    assert_ids(path, &["r"]);
    assert_ids(
        events
            .clone()
            .filter(|e| e.value::<String>("currency").is_null()),
        &["unset"],
    );
    assert_ids(
        events.clone().filter(|e| !e.value("currency").eq("EUR")),
        &["r"],
    );
    assert_ids(
        events.filter(|e| e.value("currency").eq("EUR").or(e.activity().eq("ship"))),
        &["p", "s"],
    );
}

#[test]
fn field_errors_include_empty_catalogue_owners_and_unreachable_branches() {
    let ocel = OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .object_field("invoice", "amount", DataType::String)
        .object_field("invoice", "status", DataType::String)
        .build()
        .unwrap();
    let q = Query::new(&ocel);
    assert_ids(q.events().filter(|e| e.value("amount").gt(100.0)), &[]);
    let unknown = q
        .events()
        .filter(|e| e.id().eq(e.id()).or(e.value("status").eq("open")));
    assert!(matches!(unknown.collect(), Err(QueryError::UnknownField(name)) if name == "status"));
    let invalid = q
        .events()
        .filter(|e| e.id().eq("absent"))
        .filter(|e| e.value("amount").ge(100));
    assert!(
        matches!(invalid.batches(), Err(QueryError::FieldTypeMismatch {
        name, expected: DataType::Integer
    }) if name == "amount")
    );
    let nested = q.events().filter(|e| {
        e.links()
            .objects()
            .filter(|o| o.value_at(field::boolean("status"), e.time()).eq(true))
            .exists()
    });
    assert!(
        matches!(nested.collect(), Err(QueryError::FieldTypeMismatch {
        name, expected: DataType::Boolean
    }) if name == "status")
    );
}

#[test]
fn ordered_values_compare_in_both_directions_and_keep_float_semantics() {
    let ocel = OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .event_field("pay", "deadline", DataType::Time)
        .event_field("pay", "approved", DataType::Boolean)
        .event_field("pay", "reference", DataType::String)
        .event("a", "pay", time(3))
        .event("b", "pay", time(4))
        .event_value("a", "amount", Value::Float(0.0))
        .event_value("b", "amount", Value::Float(f64::NAN))
        .event_value("a", "deadline", Value::Time(time(3)))
        .event_value("a", "approved", Value::Boolean(false))
        .event_value("a", "reference", Value::String("a"))
        .build()
        .unwrap();
    let events = Query::new(&ocel).events();
    assert_ids(events.clone().filter(|e| e.value("amount").le(0.0)), &["a"]);
    assert_ids(
        events.clone().filter(|e| !e.value("amount").gt(0.0)),
        &["a", "b"],
    );
    assert_ids(
        events.clone().filter(|e| {
            e.value("approved")
                .eq(false)
                .and(e.id().eq(e.value("reference")))
        }),
        &["a"],
    );
    assert_ids(
        events.clone().filter(|e| {
            e.time()
                .le(e.value("deadline"))
                .and(e.value(field::time("deadline")).ge(e.time()))
        }),
        &["a"],
    );
    assert_ids(events.filter(|e| e.value("deadline").lt(time(4))), &["a"]);
}

fn shipments() -> OCEL {
    OCEL::builder()
        .object_field("order", "status", DataType::String)
        .object_field("item", "status", DataType::Boolean)
        .object_field("order", "limit", DataType::Integer)
        .event_field("ship", "quantity", DataType::Integer)
        .object("o", "order")
        .object("i", "item")
        .object("p", "package")
        .object_value("o", "status", EffectiveTime::Initial, Value::String("open"))
        .object_value("o", "status", time(10), Value::String("cancelled"))
        .object_value("o", "status", time(10), Value::String("paid"))
        .object_value("o", "limit", time(10), Value::Integer(5))
        .event("early", "ship", time(9))
        .event("on_time", "ship", time(10))
        .event_value("early", "quantity", Value::Integer(4))
        .event_value("on_time", "quantity", Value::Integer(5))
        .link("early", "o", None)
        .link("on_time", "o", None)
        .link("on_time", "i", None)
        .build()
        .unwrap()
}

#[test]
fn object_fields_use_inclusive_history_and_preserve_missing_values() {
    let ocel = shipments();
    let objects = Query::new(&ocel).objects();
    let ambiguous = objects
        .clone()
        .filter(|o| o.value_at("status", time(10)).eq("paid"));
    assert!(matches!(
        ambiguous.collect(),
        Err(QueryError::AmbiguousField(_))
    ));
    assert_ids(
        objects.clone().filter(|o| {
            o.value_at(field::string("status"), time(i64::MIN))
                .eq("open")
                .and(o.value_at(field::string("status"), time(10)).eq("paid"))
        }),
        &["o"],
    );
    assert_ids(
        objects
            .clone()
            .filter(|o| o.value_at(field::boolean("status"), time(10)).is_null()),
        &["i"],
    );
    assert_ids(
        objects
            .clone()
            .filter(|o| o.value_at::<i64>("limit", time(9)).is_null()),
        &["o"],
    );
    assert_ids(
        objects.filter(|o| o.value_at("limit", time(10)).ge(5)),
        &["o"],
    );
}

#[test]
fn event_time_and_fields_are_correlated_with_the_same_linked_object() {
    let ocel = shipments();
    let q = Query::new(&ocel);
    let paid = q.events().filter(|e| {
        e.links()
            .objects()
            .filter(|o| {
                o.value_at(field::string("status"), e.time())
                    .eq("paid")
                    .and(e.value::<i64>("quantity").le(o.value_at("limit", e.time())))
            })
            .exists()
    });
    assert_ids(paid.clone(), &["on_time"]);
    assert_ids(paid.links().objects().filter(|o| o.id().eq("o")), &["o"]);
    let orders = q.objects().filter(|o| {
        o.links()
            .events()
            .filter(|e| o.value_at("limit", e.time()).eq(e.value::<i64>("quantity")))
            .exists()
    });
    assert_ids(orders, &["o"]);
}

#[test]
fn time_sources_cannot_escape_an_existence_predicate() {
    let ocel = shipments();
    let invalid = Query::new(&ocel).objects().filter(|o| {
        let mut previous = None;
        let first = o
            .links()
            .events()
            .filter(|e| {
                previous = Some(e.time());
                e.activity().eq("ship")
            })
            .exists();
        first.and(o.value_at("limit", previous.unwrap()).eq(5))
    });
    assert!(matches!(invalid.collect(), Err(QueryError::InvalidPlan(_))));
}

#[test]
fn attribute_filters_stream_in_order_across_batch_boundaries() {
    let mut builder = OCEL::builder().event_field("update", "index", DataType::Integer);
    for i in 0..4100 {
        let id = i.to_string();
        builder =
            builder
                .event(&id, "update", time(i))
                .event_value(&id, "index", Value::Integer(i));
    }
    let ocel = builder.build().unwrap();
    let path = Query::new(&ocel)
        .events()
        .filter(|e| e.value("index").ge(3));
    let all = path.collect().unwrap();
    assert_eq!(all.num_rows(), 4097);
    let mut stream = path.batches().unwrap();
    assert_eq!(stream.next().unwrap().unwrap(), all.slice(0, 4096));
    assert_eq!(stream.next().unwrap().unwrap(), all.slice(4096, 1));
    assert!(stream.next().is_none());
}
