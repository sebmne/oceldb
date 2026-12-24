//! The SQLite reader. The rules are shared with JSON (tests/import_json.rs);
//! these tests cover what is particular to the relational format.

use std::path::PathBuf;

use oceldb::io::import::{ImportError, Issue, Report};
use oceldb::{DataType, EffectiveTime, OCEL, Value};
use rusqlite::Connection;
use tempfile::TempDir;

/// The specification's example, as tools write it: times without zone,
/// changes as rows with empty cells and `ocel_changed_field`.
const EXAMPLE: &str = r#"
CREATE TABLE event_map_type (ocel_type TEXT, ocel_type_map TEXT);
CREATE TABLE object_map_type (ocel_type TEXT, ocel_type_map TEXT);
CREATE TABLE event (ocel_id TEXT PRIMARY KEY, ocel_type TEXT);
CREATE TABLE object (ocel_id TEXT PRIMARY KEY, ocel_type TEXT);
CREATE TABLE event_object (ocel_event_id TEXT, ocel_object_id TEXT, ocel_qualifier TEXT);
CREATE TABLE object_object (ocel_source_id TEXT, ocel_target_id TEXT, ocel_qualifier TEXT);
INSERT INTO event_map_type VALUES ('Create Purchase Order', 'CreatePurchaseOrder');
INSERT INTO object_map_type VALUES ('Purchase Order', 'PurchaseOrder'), ('Invoice', 'Invoice');
CREATE TABLE event_CreatePurchaseOrder (ocel_id TEXT PRIMARY KEY, ocel_time TIMESTAMP,
    po_creator VARCHAR(50), urgent BOOLEAN, cost DOUBLE, note);
CREATE TABLE object_PurchaseOrder (ocel_id TEXT, ocel_time TIMESTAMP,
    po_product TEXT, po_quantity INTEGER, ocel_changed_field TEXT);
CREATE TABLE object_Invoice (ocel_id TEXT, ocel_time TIMESTAMP, ocel_changed_field TEXT);
INSERT INTO object VALUES ('PO1', 'Purchase Order'), ('R1', 'Invoice');
INSERT INTO object_PurchaseOrder VALUES
    ('PO1', '1970-01-01 00:00:00', 'Cows', 500, NULL),
    ('PO1', '2022-01-13 12:00', NULL, 600, 'po_quantity');
INSERT INTO event VALUES ('e1', 'Create Purchase Order');
INSERT INTO event_CreatePurchaseOrder VALUES ('e1', '2022-01-09 15:00', 'Mario', 1, 12, NULL);
INSERT INTO event_object VALUES ('e1', 'PO1', 'PO'), ('e1', 'R1', NULL);
INSERT INTO object_object VALUES ('PO1', 'R1', 'billed by');
"#;

fn database(sql: &str) -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.sqlite");
    Connection::open(&path).unwrap().execute_batch(sql).unwrap();
    (dir, path)
}

fn import(sql: &str) -> Result<(OCEL, Report), ImportError> {
    let (_dir, path) = database(sql);
    OCEL::importer().import(&path)
}

fn rejected(sql: &str) -> Issue {
    match import(sql) {
        Err(error) => error.issue().unwrap_or_else(|| panic!("{error}")),
        Ok(_) => panic!("accepted"),
    }
}

#[test]
fn the_example_is_imported() {
    let (ocel, report) = import(EXAMPLE).unwrap();
    assert_eq!(
        report.warnings(),
        [],
        "times without zone are UTC in SQLite"
    );

    let fields: Vec<_> = ocel
        .activity("Create Purchase Order")
        .unwrap()
        .fields()
        .map(|f| (f.name(), f.data_type()))
        .collect();
    let declared = [
        ("po_creator", DataType::String),
        ("urgent", DataType::Boolean),
        ("cost", DataType::Float),
        ("note", DataType::String),
    ];
    assert_eq!(fields, declared, "types come from the declared SQL types");

    let e1 = ocel.event("e1").unwrap();
    assert_eq!(e1.time().as_unix_micros(), 1_641_740_400_000_000);
    assert_eq!(e1.value("urgent").unwrap(), Some(Value::Boolean(true)));
    assert_eq!(e1.value("cost").unwrap(), Some(Value::Float(12.0)));
    assert_eq!(e1.value("note").unwrap(), None, "an empty cell is no value");
    let links: Vec<_> = e1
        .links()
        .map(|l| (l.object().id(), l.qualifier()))
        .collect();
    assert_eq!(links, [("PO1", Some("PO")), ("R1", None)]);

    let po1 = ocel.object("PO1").unwrap();
    let quantity: Vec<_> = po1.history("po_quantity").unwrap().collect();
    assert_eq!(quantity[0], (EffectiveTime::Initial, Value::Integer(500)));
    assert_eq!(quantity[1].1, Value::Integer(600));
    let product: Vec<_> = po1.history("po_product").unwrap().collect();
    assert_eq!(
        product,
        [(EffectiveTime::Initial, Value::String("Cows"))],
        "no carry-forward"
    );
}

#[test]
fn structural_problems_are_syntax_errors() {
    let cases = [
        EXAMPLE.replace("object_object", "other_table"),
        EXAMPLE.replace(
            "('e1', '2022-01-09 15:00', 'Mario', 1, 12, NULL)",
            "('e9', '2022-01-09 15:00', 'Mario', 1, 12, NULL)",
        ),
        EXAMPLE.replace("('PO1', '2022-01-13 12:00'", "('R1', '2022-01-13 12:00'"),
        EXAMPLE.replace("'Mario', 1, 12", "'Mario', 1, x'00'"),
        EXAMPLE.replace("'2022-01-09 15:00', 'Mario'", "1641740400, 'Mario'"),
        EXAMPLE.replace("CREATE TABLE object_Invoice", "CREATE TABLE object_Bill"),
    ];
    for sql in &cases {
        assert_eq!(rejected(sql), Issue::Syntax, "{sql}");
    }
    let dir = tempfile::tempdir().unwrap();
    let not_a_database = dir.path().join("log.sqlite");
    std::fs::write(&not_a_database, "hello").unwrap();
    let result = OCEL::importer().import(&not_a_database);
    assert_eq!(result.err().and_then(|e| e.issue()), Some(Issue::Syntax));
}

/// A row that belongs to no record is found, also if a NULL stands beside it.
#[test]
fn rows_without_a_record_are_syntax_errors() {
    let extra_event = "INSERT INTO event_CreatePurchaseOrder VALUES
        ('e9', '2022-01-09 15:00', NULL, NULL, NULL, NULL);";
    let extra_object = "INSERT INTO object_Invoice VALUES ('R9', '2022-01-09 15:00', NULL);";
    let cases = [
        extra_event.to_owned(),
        extra_object.to_owned(),
        extra_event.replace("'e9'", "NULL"),
        extra_object.replace("'R9'", "NULL"),
        format!("{extra_event} INSERT INTO event VALUES (NULL, 'Create Purchase Order');"),
        format!("{extra_object} INSERT INTO object VALUES (NULL, 'Invoice');"),
    ];
    for sql in &cases {
        assert_eq!(
            rejected(&format!("{EXAMPLE} {sql}")),
            Issue::Syntax,
            "{sql}"
        );
    }
}

#[test]
fn unknown_tables_warn() {
    let sql = format!("{EXAMPLE} CREATE TABLE notes (x TEXT);");
    let (_, report) = import(&sql).unwrap();
    assert_eq!(report.count(Issue::UnknownContent), 1);
}

#[test]
fn the_shared_rules_apply() {
    let dangling = EXAMPLE.replace("('e1', 'R1', NULL)", "('e1', 'R9', NULL)");
    assert_eq!(rejected(&dangling), Issue::DanglingReference);
    let bad = EXAMPLE.replace("'Mario', 1, 12", "'Mario', 'maybe', 12");
    assert_eq!(rejected(&bad), Issue::ValueType);
    let time = EXAMPLE.replace("'2022-01-13 12:00'", "'soon'");
    assert_eq!(rejected(&time), Issue::Time);
}
