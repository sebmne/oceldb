//! Compiles the navigation the API promises. Nothing here runs yet.

use oceldb::{DataType, Direction, EffectiveTime, FieldError, OCEL, Value};

#[allow(dead_code)]
fn navigation(ocel: &OCEL) {
    let event = ocel.event("e1").unwrap();
    let t = event.time();
    let _: &str = event.activity().name();
    let _: Result<Option<Value>, FieldError> = event.value("amount");
    let _ = event.values().map(|(field, value)| (field.name(), value));

    for link in event.links() {
        let object = link.object();
        let _: Option<&str> = link.qualifier();
        let _: Option<Value> = object.value_at("status", t).ok().flatten();
        let _ = object
            .values_at(t)
            .map(|(field, value)| (field.name(), value));
        let _: Vec<(EffectiveTime, Value)> =
            object.history("status").into_iter().flatten().collect();
        let _: Vec<DataType> = object.otype().fields().map(|f| f.data_type()).collect();
        let _: Vec<&str> = object.trace().map(|e| e.activity().name()).collect();
        for relation in object.relations(Direction::Outgoing) {
            let _ = relation.target().id();
        }
    }

    let _ = ocel.activity("ship").map(|a| a.events().count());
    let _ = ocel.otype("order").and_then(|t| t.field("status"));
    let _: usize = ocel.directly_follows_graph().num_rows();
}

/// The docs promise that a log can be shared across threads.
#[test]
fn a_log_is_send_and_sync() {
    fn check<T: Send + Sync>() {}
    check::<oceldb::OCEL>();
    check::<oceldb::Event<'_>>();
    check::<oceldb::Object<'_>>();
}

/// Every call of a method moves the builder.
#[test]
fn a_builder_is_small() {
    assert!(size_of::<oceldb::OCELBuilder>() <= 128);
}
