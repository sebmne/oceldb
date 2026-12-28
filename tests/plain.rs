//! The types of a comparison. The Rust API cannot confuse them, but the
//! Python package can, which writes paths as plain data.

use std::sync::Arc;

use oceldb::plain::{
    self, Field, Kind, Literal, Operand, Owner, Path, Property, Scope, Step, Test,
};
use oceldb::{DataType, OCEL, PlanError, QueryError, Timestamp, Value};

/// The number of events for which the test is true, or why it is invalid.
fn count(test: impl FnOnce(Owner) -> Test) -> Result<usize, String> {
    let ocel = OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .event_field("pay", "count", DataType::Integer)
        .event("e1", "pay", Timestamp::from_unix_micros(10))
        .event_value("e1", "amount", Value::Float(100.0))
        .event_value("e1", "count", Value::Integer(3))
        .build()
        .unwrap();
    let scope = Scope::new();
    let event = Path::new(Kind::Event);
    let test = Arc::new(test(Owner::Tested(scope.clone(), event.clone())));
    let path = event.then(Step::Keep(scope, test));
    match plain::collect(&path, &ocel) {
        Ok(batch) => Ok(batch.num_rows()),
        Err(QueryError::Plan(PlanError::Invalid(reason))) => Err(reason),
        Err(error) => panic!("{error}"),
    }
}

fn value(owner: Owner, name: &str) -> Operand {
    let name = name.into();
    let field = Field {
        name,
        data_type: None,
        typed: false,
    };
    Operand::Value(owner, field)
}

fn integer(value: i64) -> Operand {
    Operand::Literal(Literal::Integer(value))
}

fn float(value: f64) -> Operand {
    Operand::Literal(Literal::Float(value))
}

#[test]
fn an_integer_next_to_a_float_means_the_float() {
    let amount = |o| value(o, "amount");
    assert_eq!(count(|o| Test::Less(integer(99), amount(o))), Ok(1));
    assert_eq!(count(|o| Test::Less(amount(o), integer(100))), Ok(0));
    assert_eq!(
        count(|o| Test::In(amount(o), vec![float(0.5), integer(100)])),
        Ok(1)
    );
    // The next float is one more.
    let error = Err("a value of type float is compared with one of type integer".into());
    assert_eq!(
        count(|o| Test::In(amount(o), vec![integer(i64::MAX)])),
        error
    );
}

#[test]
fn other_types_are_never_converted() {
    let error = |a, b| {
        Err(format!(
            "a value of type {a} is compared with one of type {b}"
        ))
    };
    let id = |o| Operand::Property(o, Property::Id);
    let time = |o| Operand::Property(o, Property::Time);
    assert_eq!(
        count(|o| Test::Less(value(o, "count"), float(4.0))),
        error("integer", "float")
    );
    assert_eq!(
        count(|o| Test::In(id(o), vec![integer(1)])),
        error("string", "integer")
    );
    assert_eq!(
        count(|o| Test::LessOrEqual(time(o), integer(1))),
        error("time", "integer")
    );
}

#[test]
fn text_has_no_order_and_only_times_can_be_moved() {
    let id = |o| Operand::Property(o, Property::Id);
    let text = Err("values of type string have no order".into());
    assert_eq!(count(|o: Owner| Test::Less(id(o.clone()), id(o))), text);
    let moved = |o| Operand::Shifted(Box::new(value(o, "amount")), 1);
    let error = Err("a time is needed here, not a value of type float".into());
    assert_eq!(count(|o| Test::Less(moved(o), integer(1))), error);
}
