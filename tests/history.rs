//! Object values over time (H).

use oceldb::{
    BuildError, DataType, EffectiveTime, FieldError, OCEL, OCELBuilder, Timestamp, Value,
};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

fn s(text: &str) -> Value<'_> {
    Value::String(text)
}

/// Two orders and an item; values given out of order on purpose.
fn sample() -> OCELBuilder {
    OCEL::builder()
        .object_field("order", "status", DataType::String)
        .object_field("order", "price", DataType::Float)
        .object_field("item", "weight", DataType::Integer)
        .object("i1", "item")
        .object("o1", "order")
        .object("o2", "order")
        .object_value("o1", "status", t(10), s("paid"))
        .object_value("o1", "status", EffectiveTime::Initial, s("open"))
        .object_value("o1", "status", t(30), s("shipped"))
        .object_value("o1", "price", t(10), Value::Float(9.5))
        .object_value("o2", "status", t(20), s("paid"))
        .object_value("i1", "weight", EffectiveTime::Initial, Value::Integer(3))
}

#[test]
fn value_at_follows_the_example_in_the_docs() {
    let ocel = sample().build().unwrap();
    let o1 = ocel.object("o1").unwrap();
    assert_eq!(o1.value_at("status", t(9)).unwrap(), Some(s("open")));
    assert_eq!(
        o1.value_at("status", t(10)).unwrap(),
        Some(s("paid")),
        "change at t counts"
    );
    assert_eq!(o1.value_at("status", t(29)).unwrap(), Some(s("paid")));
    assert_eq!(o1.value_at("status", t(1000)).unwrap(), Some(s("shipped")));
    assert_eq!(
        o1.value_at("status", t(i64::MIN)).unwrap(),
        Some(s("open")),
        "initial is before every time"
    );
}

#[test]
fn without_an_initial_value_early_reads_are_unknown() {
    let ocel = sample().build().unwrap();
    let o2 = ocel.object("o2").unwrap();
    assert_eq!(o2.value_at("status", t(19)).unwrap(), None);
    assert_eq!(o2.value_at("status", t(20)).unwrap(), Some(s("paid")));
    assert_eq!(
        o2.value_at("price", t(100)).unwrap(),
        None,
        "declared, never set"
    );
    assert_eq!(
        o2.value_at("weight", t(100)),
        Err(FieldError::Undeclared("weight".into())),
        "not declared on order"
    );
}

#[test]
fn history_lists_initial_then_dated_values() {
    let ocel = sample().build().unwrap();
    let h: Vec<_> = ocel
        .object("o1")
        .unwrap()
        .history("status")
        .unwrap()
        .collect();
    assert_eq!(
        h,
        [
            (EffectiveTime::Initial, s("open")),
            (EffectiveTime::At(t(10)), s("paid")),
            (EffectiveTime::At(t(30)), s("shipped")),
        ]
    );
    assert_eq!(
        ocel.object("o2").unwrap().history("price").unwrap().len(),
        0
    );
    assert!(ocel.object("o2").unwrap().history("nope").is_err());
}

#[test]
fn values_at_is_the_state_at_a_time() {
    let ocel = sample().build().unwrap();
    let o1 = ocel.object("o1").unwrap();
    let state = |time| -> Vec<_> { o1.values_at(t(time)).map(|(f, v)| (f.name(), v)).collect() };
    assert_eq!(state(5), [("status", s("open"))]);
    assert_eq!(
        state(10),
        [("status", s("paid")), ("price", Value::Float(9.5))]
    );
    let i1: Vec<_> = ocel.object("i1").unwrap().values_at(t(0)).collect();
    assert_eq!(i1.len(), 1);
}

#[test]
fn at_equal_times_the_last_input_wins() {
    let ocel = sample()
        .object_value("o2", "status", t(20), s("refunded"))
        .object_value("o2", "status", EffectiveTime::Initial, s("a"))
        .object_value("o2", "status", EffectiveTime::Initial, s("b"))
        .build()
        .unwrap();
    let o2 = ocel.object("o2").unwrap();
    assert_eq!(o2.value_at("status", t(20)).unwrap(), Some(s("refunded")));
    assert_eq!(o2.value_at("status", t(0)).unwrap(), Some(s("b")));
    let times: Vec<_> = o2.history("status").unwrap().map(|(at, _)| at).collect();
    assert_eq!(
        times,
        [
            EffectiveTime::Initial,
            EffectiveTime::Initial,
            EffectiveTime::At(t(20)),
            EffectiveTime::At(t(20))
        ]
    );
}

#[test]
fn bad_object_values_are_rejected() {
    let r = sample().object_value("o9", "status", t(1), s("x")).build();
    assert!(matches!(r, Err(BuildError::UnknownId(id)) if id == "o9"));
    let r = sample()
        .object_value("o1", "weight", t(1), Value::Integer(1))
        .build();
    assert!(matches!(r, Err(BuildError::UnknownField(f)) if f == "weight"));
    let r = sample().object_value("o1", "price", t(1), s("x")).build();
    assert!(matches!(r, Err(BuildError::TypeMismatch(f)) if f == "price"));
}

#[test]
fn histories_survive_writing_and_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    sample().write(&path).unwrap();
    let ocel = OCEL::open(&path).unwrap();
    let o1 = ocel.object("o1").unwrap();
    assert_eq!(o1.value_at("status", t(15)).unwrap(), Some(s("paid")));
    assert_eq!(o1.history("status").unwrap().count(), 3);
}

#[test]
fn many_objects_find_their_histories() {
    let mut b = OCEL::builder()
        .object_field("x", "n", DataType::Integer)
        .object_field("y", "n", DataType::Integer);
    for i in 0..500 {
        let id = format!("o{i}");
        b = b.object(&id, if i % 2 == 0 { "x" } else { "y" });
        for k in (0..i % 5).rev() {
            b = b.object_value(&id, "n", t(k), Value::Integer(i * 10 + k));
        }
    }
    let ocel = b.build().unwrap();
    for i in 0..500 {
        let o = ocel.object(&format!("o{i}")).unwrap();
        assert_eq!(o.history("n").unwrap().len(), (i % 5) as usize);
        let expect = if i % 5 == 0 {
            None
        } else {
            Some(Value::Integer(i * 10 + i % 5 - 1))
        };
        assert_eq!(o.value_at("n", t(100)).unwrap(), expect);
    }
}

#[test]
fn a_resolved_field_reads_like_its_name() {
    let ocel = sample().build().unwrap();
    let status = ocel.otype("order").unwrap().field("status").unwrap();
    for o in ocel.otype("order").unwrap().objects() {
        assert_eq!(
            o.value_at(status, t(15)).unwrap(),
            o.value_at("status", t(15)).unwrap()
        );
        assert_eq!(
            o.history(status).unwrap().count(),
            o.history("status").unwrap().count()
        );
    }
}

#[test]
fn a_field_of_another_type_or_log_is_an_error() {
    let ocel = sample().build().unwrap();
    let weight = ocel.otype("item").unwrap().field("weight").unwrap();
    assert_eq!(
        ocel.object("o1").unwrap().value_at(weight, t(0)),
        Err(FieldError::WrongOwner("weight".into()))
    );
    assert_eq!(
        ocel.object("i1").unwrap().value_at(weight, t(0)).unwrap(),
        Some(Value::Integer(3))
    );
    let other = sample().build().unwrap();
    let foreign = other.otype("item").unwrap().field("weight").unwrap();
    assert_eq!(
        ocel.object("i1").unwrap().value_at(foreign, t(0)),
        Err(FieldError::OtherLog)
    );
}

#[test]
fn sparse_fields_across_many_objects_read_like_dense_ones() {
    // 300 objects (five occupancy words), values on every 7th for `a`,
    // on the first and last only for `b`, none for `c`.
    let mut b = OCEL::builder()
        .object_field("x", "a", DataType::Integer)
        .object_field("x", "b", DataType::Integer)
        .object_field("x", "c", DataType::Integer);
    for i in 0..300 {
        b = b.object(&format!("x{i}"), "x");
    }
    for i in (0..300).step_by(7) {
        let id = format!("x{i}");
        b = b
            .object_value(&id, "a", EffectiveTime::Initial, Value::Integer(i))
            .object_value(&id, "a", t(i + 1), Value::Integer(-i));
    }
    b = b
        .object_value("x0", "b", t(5), Value::Integer(100))
        .object_value("x299", "b", t(5), Value::Integer(299));
    let ocel = b.build().unwrap();
    for i in 0..300i64 {
        let o = ocel.object(&format!("x{i}")).unwrap();
        let (a, late) = if i % 7 == 0 {
            (Some(Value::Integer(i)), Some(Value::Integer(-i)))
        } else {
            (None, None)
        };
        assert_eq!(o.value_at("a", t(i)).unwrap(), a, "x{i}");
        assert_eq!(o.value_at("a", t(1000)).unwrap(), late, "x{i}");
        assert_eq!(
            o.history("a").unwrap().len(),
            if i % 7 == 0 { 2 } else { 0 }
        );
        let b = match i {
            0 => Some(Value::Integer(100)),
            299 => Some(Value::Integer(299)),
            _ => None,
        };
        assert_eq!(o.value_at("b", t(5)).unwrap(), b, "x{i}");
        assert_eq!(o.history("c").unwrap().len(), 0);
        assert_eq!(
            o.values_at(t(1000)).count(),
            usize::from(a.is_some()) + usize::from(b.is_some())
        );
    }
}
