//! Which questions about values are errors and which have no answer.

use oceldb::{DataType, FieldError, OCEL, OCELBuilder, Timestamp};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

fn sample() -> OCELBuilder {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .object_field("order", "status", DataType::String)
        .event("e1", "pay", t(1))
        .object("o1", "order")
}

#[test]
fn a_known_field_without_assignment_has_no_value() {
    let ocel = sample().build().unwrap();
    assert_eq!(ocel.event("e1").unwrap().value("amount"), Ok(None));
    let o1 = ocel.object("o1").unwrap();
    assert_eq!(o1.value_at("status", t(9)), Ok(None));
    assert_eq!(o1.history("status").unwrap().count(), 0);
    assert_eq!(o1.values_at(t(9)).count(), 0);
}

#[test]
fn a_clone_accepts_a_resolved_field_another_opening_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    let ocel = sample().write(&path).unwrap();
    let status = ocel.otype("order").unwrap().field("status").unwrap();

    let clone = ocel.clone();
    assert_eq!(clone.object("o1").unwrap().value_at(status, t(1)), Ok(None));

    let again = OCEL::open(&path).unwrap();
    assert_eq!(
        again.object("o1").unwrap().value_at(status, t(1)),
        Err(FieldError::OtherLog)
    );
}
