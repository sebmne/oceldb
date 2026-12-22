//! Attribute columns are part of a binding's output, independent of traversal.

use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType as ArrowType, TimeUnit};
use oceldb::query::{Traversal, binding, field};
use oceldb::{DataType, EffectiveTime, OCEL, Query, QueryError, Timestamp, Value};

fn time(t: i64) -> Timestamp {
    Timestamp::from_unix_micros(t)
}

fn column<'a, A: Array + 'static>(batch: &'a RecordBatch, name: &str) -> &'a A {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap()
}

fn names(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn both<S>(path: &Traversal<'_, S>) -> RecordBatch {
    let batch = path.collect().unwrap();
    let mut offset = 0;
    for part in path.batches().unwrap() {
        let part = part.unwrap();
        assert_eq!(part, batch.slice(offset, part.num_rows()));
        offset += part.num_rows();
    }
    assert_eq!(offset, batch.num_rows());
    batch
}

#[test]
fn root_event_columns_have_declared_types_and_survive_the_store() {
    let batch = {
        let ocel = OCEL::builder()
            .event_field("pay", "count", DataType::Integer)
            .event_field("pay", "amount", DataType::Float)
            .event_field("pay", "approved", DataType::Boolean)
            .event_field("pay", "due", DataType::Time)
            .event_field("pay", "currency", DataType::String)
            .event("p", "pay", time(0))
            .event("unset", "pay", time(1))
            .event("s", "ship", time(2))
            .event_value("p", "count", Value::Integer(-7))
            .event_value("p", "amount", Value::Float(1.25))
            .event_value("p", "approved", Value::Boolean(false))
            .event_value("p", "due", Value::Time(time(-33)))
            .event_value("p", "currency", Value::String(""))
            .build()
            .unwrap();
        let payment = binding::event("p");
        let fields = payment
            .include("currency")
            .include("amount")
            .include(field::boolean("approved"))
            .include("due")
            .include("count");
        let events = Query::new(&ocel).events().bind(fields);
        let batch = both(&events);
        let empty = both(&events.with_id("absent"));
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(empty.schema(), batch.schema());
        batch
    };
    assert_eq!(
        names(&batch),
        [
            "p.id",
            "p.activity",
            "p.time",
            "p.currency",
            "p.amount",
            "p.approved",
            "p.due",
            "p.count"
        ]
    );
    for col in &batch.columns()[3..] {
        assert!(col.is_valid(0) && col.is_null(1) && col.is_null(2));
    }
    assert!(batch.schema().fields()[3..].iter().all(|f| f.is_nullable()));
    assert_eq!(
        column::<LargeStringArray>(&batch, "p.currency").value(0),
        ""
    );
    assert_eq!(column::<Float64Array>(&batch, "p.amount").value(0), 1.25);
    assert!(!column::<BooleanArray>(&batch, "p.approved").value(0));
    let due = column::<TimestampMicrosecondArray>(&batch, "p.due");
    assert_eq!(
        due.data_type(),
        &ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(due.value(0), -33);
    assert_eq!(column::<Int64Array>(&batch, "p.count").value(0), -7);
}

fn payments() -> OCEL {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .object_field("order", "status", DataType::String)
        .object_field("order", "priority", DataType::Integer)
        .object("a", "order")
        .object("b", "order")
        .object("x", "item")
        .event("p", "pay", time(4))
        .event("q", "pay", time(5))
        .event_value("p", "amount", Value::Float(10.0))
        .event_value("q", "amount", Value::Float(20.0))
        .link("p", "a", None)
        .link("p", "a", None)
        .link("q", "a", None)
        .link("q", "b", None)
        .object_value("a", "status", EffectiveTime::Initial, Value::String("open"))
        .object_value("a", "status", time(5), Value::String("paid"))
        .object_value("a", "priority", time(6), Value::Integer(3))
        .build()
        .unwrap()
}

#[test]
fn object_history_uses_each_bound_event_time_and_preserves_distinct_pairs() {
    let ocel = payments();
    let payment = binding::event("payment");
    let order = binding::object("order");
    let path = Query::new(&ocel)
        .events()
        .bind(payment.include("amount"))
        .objects()
        .bind(
            order
                .include_at("status", payment.time())
                .include_at(field::integer("priority"), time(6)),
        )
        .filter(|_| {
            payment
                .value("amount")
                .gt(0.0)
                .and(order.otype().eq("order"))
        });
    let batch = both(&path);
    assert_eq!(
        names(&batch),
        [
            "payment.id",
            "payment.activity",
            "payment.time",
            "payment.amount",
            "order.id",
            "order.otype",
            "order.status",
            "order.priority"
        ]
    );
    assert_eq!(
        column::<Float64Array>(&batch, "payment.amount")
            .values()
            .as_ref(),
        &[10., 20., 20.]
    );
    assert_eq!(
        column::<LargeStringArray>(&batch, "order.status")
            .iter()
            .collect::<Vec<_>>(),
        [Some("open"), Some("paid"), None]
    );
    assert_eq!(
        column::<Int64Array>(&batch, "order.priority")
            .iter()
            .collect::<Vec<_>>(),
        [Some(3), Some(3), None]
    );
    // Output nulls are independent of filter semantics.
    let paid = both(&path.filter(|_| order.value_at("status", payment.time()).eq("paid")));
    assert_eq!(paid.num_rows(), 1);
    assert_eq!(
        column::<LargeStringArray>(&paid, "payment.id").value(0),
        "q"
    );
}

#[test]
fn object_root_supports_literal_time_and_unbound_final_roles_keep_their_schema() {
    let ocel = payments();
    let order = binding::object("order");
    let spec = order.include_at("status", time(4));
    let objects = Query::new(&ocel).objects().bind(spec.clone());
    let batch = both(&objects);
    assert_eq!(
        column::<LargeStringArray>(&batch, "order.status")
            .iter()
            .collect::<Vec<_>>(),
        [Some("open"), None, None]
    );
    let pairs = both(&objects.events());
    assert_eq!(
        names(&pairs),
        [
            "order.id",
            "order.otype",
            "order.status",
            "id",
            "activity",
            "time"
        ]
    );
    assert_eq!(pairs.num_rows(), 3);
    let at_id = both(&Query::new(&ocel).objects().with_id("a").bind(spec));
    assert_eq!(at_id, batch.slice(0, 1));
}

#[test]
fn explicit_types_select_declarations_without_converting_other_values() {
    let ocel = OCEL::builder()
        .event_field("a", "mixed", DataType::Integer)
        .event_field("b", "mixed", DataType::Float)
        .object_field("x", "mixed", DataType::String)
        .object_field("y", "mixed", DataType::Boolean)
        .event("1", "a", time(0))
        .event("2", "b", time(1))
        .event_value("1", "mixed", Value::Integer(3))
        .event_value("2", "mixed", Value::Float(4.0))
        .object("x", "x")
        .object("y", "y")
        .object_value("x", "mixed", time(0), Value::String("yes"))
        .object_value("y", "mixed", time(0), Value::Boolean(true))
        .link("1", "x", None)
        .link("2", "y", None)
        .build()
        .unwrap();
    let query = Query::new(&ocel);
    let e = binding::event("e");
    let o = binding::object("o");
    let path = query
        .events()
        .bind(e.include(field::integer("mixed")))
        .objects()
        .bind(o.include_at(field::boolean("mixed"), e.time()));
    let batch = both(&path);
    assert_eq!(
        column::<Int64Array>(&batch, "e.mixed")
            .iter()
            .collect::<Vec<_>>(),
        [Some(3), None]
    );
    assert_eq!(
        column::<BooleanArray>(&batch, "o.mixed")
            .iter()
            .collect::<Vec<_>>(),
        [None, Some(true)]
    );
    let invalid = query.events().with_activity("a").bind(e.include("mixed"));
    assert!(matches!(
        invalid.collect(),
        Err(QueryError::AmbiguousField(_))
    ));
    assert!(matches!(
        query
            .objects()
            .with_otype("x")
            .bind(o.include_at("mixed", time(0)))
            .batches(),
        Err(QueryError::AmbiguousField(_))
    ));
}

#[test]
fn errors_are_reported_before_scanning_even_for_empty_results() {
    let ocel = payments();
    let query = Query::new(&ocel);
    let events = query.events().with_id("absent");
    let objects = query.objects().with_id("absent");
    let payment = binding::event("payment");
    let order = binding::object("order");
    assert!(matches!(
        events.clone().bind(payment.include("missing")).batches(),
        Err(QueryError::UnknownField(_))
    ));
    assert!(matches!(
        objects
            .clone()
            .bind(order.include_at(field::float("status"), time(0)))
            .collect(),
        Err(QueryError::FieldTypeMismatch { .. })
    ));
    for spec in [
        payment.include("amount").include("amount"),
        payment.include("id"),
        payment.include("time"),
        payment.include("activity"),
    ] {
        assert!(matches!(
            events.clone().bind(spec).collect(),
            Err(QueryError::InvalidPlan(_))
        ));
    }
    for spec in [
        order.include_at("otype", time(0)),
        order
            .include_at("status", time(0))
            .include_at("status", time(1)),
        order.include_at("status", payment.time()),
    ] {
        assert!(matches!(
            objects.clone().bind(spec).batches(),
            Err(QueryError::InvalidPlan(_))
        ));
    }
    let invalid = objects
        .clone()
        .bind(order.include_at("status", payment.time()))
        .events()
        .bind(payment);
    assert!(matches!(invalid.collect(), Err(QueryError::InvalidPlan(_))));
    let wrong = objects
        .bind("payment")
        .events()
        .objects()
        .bind(order.include_at("status", payment.time()));
    assert!(matches!(wrong.collect(), Err(QueryError::InvalidPlan(_))));
}

#[test]
fn all_null_first_batch_has_the_same_schema_as_later_values() {
    let mut builder = OCEL::builder().event_field("pay", "amount", DataType::Float);
    for i in 0..4096 {
        builder = builder.event(&i.to_string(), "ship", time(i));
    }
    let ocel = builder
        .event("p", "pay", time(4096))
        .event_value("p", "amount", Value::Float(2.0))
        .build()
        .unwrap();
    let batch = both(
        &Query::new(&ocel)
            .events()
            .bind(binding::event("event").include("amount")),
    );
    let amounts = column::<Float64Array>(&batch, "event.amount");
    assert_eq!(amounts.null_count(), 4096);
    assert_eq!(amounts.value(4096), 2.0);
}
