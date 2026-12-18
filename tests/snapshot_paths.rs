//! An open log reads only its own files, whatever happens to the paths
//! it was opened by. Its own test binary: it changes the working directory.

use oceldb::{DataType, OCEL, Timestamp, Value};

fn write(dir: &std::path::Path, text: &str) {
    OCEL::builder()
        .event_field("pay", "note", DataType::String)
        .object_field("order", "status", DataType::String)
        .event("e1", "pay", Timestamp::from_unix_micros(1))
        .event_value("e1", "note", Value::String(text))
        .object("o1", "order")
        .object_value(
            "o1",
            "status",
            Timestamp::from_unix_micros(1),
            Value::String(text),
        )
        .write(dir.join("log"))
        .unwrap();
}

#[test]
fn changing_the_working_directory_changes_no_value() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    write(a.path(), "alpha");
    write(b.path(), "bravo");

    let before = std::env::current_dir().unwrap();
    std::env::set_current_dir(a.path()).unwrap();
    let ocel = OCEL::open("log").unwrap();
    let event = ocel.event("e1").unwrap();
    assert_eq!(event.value("note").unwrap(), Some(Value::String("alpha")));

    std::env::set_current_dir(b.path()).unwrap();
    let object = ocel.object("o1").unwrap();
    let status = object
        .value_at("status", Timestamp::from_unix_micros(5))
        .unwrap();
    std::env::set_current_dir(before).unwrap();
    assert_eq!(status, Some(Value::String("alpha")));
}
