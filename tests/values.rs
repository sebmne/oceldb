//! Fields and event values.

use oceldb::{BuildError, DataType, FieldError, OCEL, OCELBuilder, Timestamp, Value};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

/// Two activities with interleaved events, so ranks differ from positions.
fn sample() -> OCELBuilder {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .event_field("pay", "method", DataType::String)
        .event_field("ship", "weight", DataType::Integer)
        .event_field("ship", "express", DataType::Boolean)
        .event_field("ship", "due", DataType::Time)
        .object_field("order", "price", DataType::Float)
        .object_field("order", "status", DataType::String)
        .event("s1", "ship", t(10))
        .event("p1", "pay", t(20))
        .event("s2", "ship", t(30))
        .event("p2", "pay", t(40))
        .event_value("p1", "amount", Value::Float(9.5))
        .event_value("p1", "method", Value::String("card"))
        .event_value("p2", "amount", Value::Float(20.0))
        .event_value("s1", "weight", Value::Integer(3))
        .event_value("s2", "weight", Value::Integer(7))
        .event_value("s2", "express", Value::Boolean(true))
        .event_value("s2", "due", Value::Time(t(99)))
}

#[test]
fn fields_are_listed_per_owner_in_declaration_order() {
    let ocel = sample().build().unwrap();
    let ship: Vec<_> = ocel
        .activity("ship")
        .unwrap()
        .fields()
        .map(|f| (f.name(), f.data_type()))
        .collect();
    assert_eq!(
        ship,
        [
            ("weight", DataType::Integer),
            ("express", DataType::Boolean),
            ("due", DataType::Time)
        ]
    );
    let order: Vec<_> = ocel
        .otype("order")
        .unwrap()
        .fields()
        .map(|f| f.name())
        .collect();
    assert_eq!(order, ["price", "status"]);
    assert!(ocel.activity("pay").unwrap().field("weight").is_none());
    assert_eq!(
        ocel.otype("order")
            .unwrap()
            .field("status")
            .unwrap()
            .data_type(),
        DataType::String
    );
}

#[test]
fn an_event_reads_its_values() {
    let ocel = sample().build().unwrap();
    let p1 = ocel.event("p1").unwrap();
    assert_eq!(p1.value("amount").unwrap(), Some(Value::Float(9.5)));
    assert_eq!(p1.value("method").unwrap(), Some(Value::String("card")));
    let p2 = ocel.event("p2").unwrap();
    assert_eq!(p2.value("amount").unwrap(), Some(Value::Float(20.0)));
    assert_eq!(p2.value("method").unwrap(), None, "declared but unset");
    assert_eq!(
        p2.value("weight"),
        Err(FieldError::Undeclared("weight".into())),
        "not declared on pay"
    );
    let s2 = ocel.event("s2").unwrap();
    assert_eq!(s2.value("weight").unwrap(), Some(Value::Integer(7)));
    assert_eq!(s2.value("express").unwrap(), Some(Value::Boolean(true)));
    assert_eq!(s2.value("due").unwrap(), Some(Value::Time(t(99))));
}

#[test]
fn values_skips_unset_fields() {
    let ocel = sample().build().unwrap();
    let s1: Vec<_> = ocel
        .event("s1")
        .unwrap()
        .values()
        .map(|(f, v)| (f.name(), v))
        .collect();
    assert_eq!(s1, [("weight", Value::Integer(3))]);
    let s2: Vec<_> = ocel
        .event("s2")
        .unwrap()
        .values()
        .map(|(f, _)| f.name())
        .collect();
    assert_eq!(s2, ["weight", "express", "due"]);
}

#[test]
fn an_activity_without_values_has_none() {
    let ocel = sample().event("x", "other", t(5)).build().unwrap();
    assert_eq!(ocel.event("x").unwrap().values().count(), 0);
}

#[test]
fn an_undeclared_field_is_rejected() {
    let result = sample()
        .event_value("p1", "weight", Value::Integer(1))
        .build();
    assert!(matches!(result, Err(BuildError::UnknownField(f)) if f == "weight"));
}

#[test]
fn a_value_of_the_wrong_type_is_rejected() {
    let result = sample()
        .event_value("p2", "method", Value::Integer(1))
        .build();
    assert!(matches!(result, Err(BuildError::TypeMismatch(f)) if f == "method"));
}

#[test]
fn redeclaring_a_field_with_another_type_is_rejected() {
    let same = sample()
        .event_field("pay", "amount", DataType::Float)
        .build();
    assert!(same.is_ok());
    let other = sample()
        .event_field("pay", "amount", DataType::Integer)
        .build();
    assert!(matches!(other, Err(BuildError::TypeMismatch(f)) if f == "amount"));
}

#[test]
fn two_values_for_one_field_are_rejected() {
    let result = sample()
        .event_value("p1", "amount", Value::Float(1.0))
        .build();
    assert!(matches!(result, Err(BuildError::DuplicateValue(e, f)) if e == "p1" && f == "amount"));
}

#[test]
fn a_value_for_an_unknown_event_is_rejected() {
    let result = sample()
        .event_value("p9", "amount", Value::Float(1.0))
        .build();
    assert!(matches!(result, Err(BuildError::UnknownId(e)) if e == "p9"));
}

#[test]
fn values_survive_writing_and_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    sample().write(&path).unwrap();
    let ocel = OCEL::open(&path).unwrap();
    assert_eq!(
        ocel.event("p1").unwrap().value("method").unwrap(),
        Some(Value::String("card"))
    );
    assert_eq!(
        ocel.event("s2").unwrap().value("due").unwrap(),
        Some(Value::Time(t(99)))
    );
}

#[test]
fn many_events_find_their_slots() {
    let mut b = OCEL::builder()
        .event_field("a", "n", DataType::Integer)
        .event_field("b", "n", DataType::Integer);
    for i in 0..1000 {
        let act = if i % 3 == 0 { "a" } else { "b" };
        b = b.event(&format!("e{i}"), act, t(1000 - i)).event_value(
            &format!("e{i}"),
            "n",
            Value::Integer(i),
        );
    }
    let ocel = b.build().unwrap();
    for i in 0..1000 {
        assert_eq!(
            ocel.event(&format!("e{i}")).unwrap().value("n").unwrap(),
            Some(Value::Integer(i))
        );
    }
}

#[test]
fn an_event_reads_a_resolved_field() {
    let ocel = sample().build().unwrap();
    let amount = ocel.activity("pay").unwrap().field("amount").unwrap();
    assert_eq!(
        ocel.event("p1").unwrap().value(amount).unwrap(),
        Some(Value::Float(9.5))
    );
    assert_eq!(
        ocel.event("s1").unwrap().value(amount),
        Err(FieldError::WrongOwner("amount".into())),
        "field of another activity"
    );
    let price = ocel.otype("order").unwrap().field("price").unwrap();
    assert_eq!(
        ocel.event("p1").unwrap().value(price),
        Err(FieldError::WrongOwner("price".into())),
        "object field"
    );
}
