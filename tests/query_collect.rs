//! A query without steps returns every record of its kind.

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use oceldb::{OCEL, Query, Timestamp};

fn log() -> OCEL {
    let at = Timestamp::from_unix_micros;
    OCEL::builder()
        .object("i1", "item")
        .object("ä", "order")
        .object("i2", "item")
        .event("late", "pay", at(20))
        .event("early", "create", at(-5))
        .event("same", "pay", at(20))
        .link("late", "ä", None)
        .link("late", "ä", None)
        .build()
        .unwrap()
}

/// The rows in a fixed order, because a query promises none.
fn rows(batch: &RecordBatch) -> Vec<Vec<String>> {
    let cell = |column: &dyn Array, row| match column.data_type() {
        DataType::LargeUtf8 => column.as_string::<i64>().value(row).to_owned(),
        _ => column
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
    };
    let row = |row| batch.columns().iter().map(|c| cell(c, row)).collect();
    let mut rows: Vec<Vec<String>> = (0..batch.num_rows()).map(row).collect();
    rows.sort();
    rows
}

#[test]
fn events_have_their_id_activity_and_time() {
    let batch = Query::new(&log()).events().collect().unwrap();
    assert_eq!(
        rows(&batch),
        [
            ["early", "create", "-5"],
            ["late", "pay", "20"],
            ["same", "pay", "20"]
        ]
    );
}

#[test]
fn objects_have_their_id_and_type() {
    let batch = Query::new(&log()).objects().collect().unwrap();
    assert_eq!(
        rows(&batch),
        [["i1", "item"], ["i2", "item"], ["ä", "order"]]
    );
}

#[test]
fn the_columns_do_not_depend_on_the_rows() {
    let empty = OCEL::builder().build().unwrap();
    let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let text = DataType::LargeUtf8;
    for ocel in [&log(), &empty] {
        let columns = |batch: RecordBatch| -> Vec<_> {
            let schema = batch.schema();
            assert!(schema.fields().iter().all(|field| !field.is_nullable()));
            let column = |f: &arrow_schema::FieldRef| (f.name().clone(), f.data_type().clone());
            schema.fields().iter().map(column).collect()
        };
        let query = Query::new(ocel);
        assert_eq!(
            columns(query.events().collect().unwrap()),
            [
                ("id".into(), text.clone()),
                ("activity".into(), text.clone()),
                ("time".into(), time.clone())
            ]
        );
        assert_eq!(
            columns(query.objects().collect().unwrap()),
            [("id".into(), text.clone()), ("otype".into(), text.clone())]
        );
    }
    assert_eq!(Query::new(&empty).events().collect().unwrap().num_rows(), 0);
}

#[test]
fn a_query_runs_as_often_as_it_is_collected() {
    let ocel = log();
    let events = Query::new(&ocel).events();
    let first = events.collect().unwrap();
    std::thread::scope(|scope| {
        let other = scope.spawn(|| events.collect().unwrap());
        assert_eq!(events.collect().unwrap(), first);
        assert_eq!(other.join().unwrap(), first);
    });
}
