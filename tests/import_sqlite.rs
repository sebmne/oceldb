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

fn skipping(sql: &str) -> (OCEL, Report) {
    let (_dir, path) = database(sql);
    let importer = OCEL::importer().skip_invalid(true);
    importer
        .import(&path)
        .unwrap_or_else(|e| panic!("{e}: {sql}"))
}

fn counts(report: &Report) -> Vec<(Issue, u64)> {
    let warnings = report.warnings().iter();
    warnings.map(|w| (w.issue, w.count)).collect()
}

#[test]
fn object_values_without_a_time_are_initial_with_a_warning() {
    let null = EXAMPLE.replace("('PO1', '1970-01-01 00:00:00'", "('PO1', NULL");
    // A table without the column, as pm4py writes it for a type whose objects
    // never change.
    let column = null
        .replace(
            "object_PurchaseOrder (ocel_id TEXT, ocel_time TIMESTAMP,",
            "object_PurchaseOrder (ocel_id TEXT,",
        )
        .replace("('PO1', NULL, ", "('PO1', ")
        .replace("('PO1', '2022-01-13 12:00', ", "('PO1', ");
    for (sql, count) in [(null, 2), (column, 3)] {
        let (ocel, report) = import(&sql).unwrap();
        assert_eq!(
            report.count(Issue::MissingTime),
            count,
            "one for each value"
        );
        let po1 = ocel.object("PO1").unwrap();
        let first = po1.history("po_quantity").unwrap().next();
        assert_eq!(first, Some((EffectiveTime::Initial, Value::Integer(500))));
    }
    // Without a value, there is nothing to warn about.
    let empty = format!("{EXAMPLE} INSERT INTO object_Invoice VALUES ('R1', NULL, NULL);");
    assert_eq!(import(&empty).unwrap().1.warnings(), []);
}

#[test]
fn a_type_that_is_listed_twice_is_read_once() {
    let sql = EXAMPLE.to_owned()
        + "INSERT INTO object_map_type VALUES ('Purchase Order', 'purchaseorder');
           INSERT INTO event_map_type VALUES ('Create Purchase Order', 'CreatePurchaseOrder');";
    let (expected, _) = import(EXAMPLE).unwrap();
    let (ocel, report) = import(&sql).unwrap();
    assert_eq!(counts(&report), [(Issue::DuplicateDeclaration, 2)]);
    for name in ["po_product", "po_quantity"] {
        let history = |ocel: &OCEL| {
            let history = ocel.object("PO1").unwrap().history(name).unwrap();
            history
                .map(|(t, v)| format!("{t:?} {v:?}"))
                .collect::<Vec<_>>()
        };
        assert_eq!(history(&ocel), history(&expected));
    }
    assert_eq!(ocel.events().len(), 1);
}

#[test]
fn an_event_needs_a_time() {
    let null = EXAMPLE.replace("('e1', '2022-01-09 15:00'", "('e1', NULL");
    let column = EXAMPLE
        .replace(
            "event_CreatePurchaseOrder (ocel_id TEXT PRIMARY KEY, ocel_time TIMESTAMP,",
            "event_CreatePurchaseOrder (ocel_id TEXT PRIMARY KEY,",
        )
        .replace("('e1', '2022-01-09 15:00', ", "('e1', ");
    for sql in [null, column] {
        assert_eq!(rejected(&sql), Issue::Syntax);
        let (ocel, report) = skipping(&sql);
        assert_eq!(ocel.events().len(), 0);
        // The links are in a table of their own.
        let expected = [(Issue::Syntax, 1), (Issue::DanglingReference, 2)];
        assert_eq!(counts(&report), expected);
    }
}

#[test]
fn invalid_rows_and_cells_are_skipped() {
    let sql = format!(
        "{EXAMPLE}
        INSERT INTO event VALUES
            (NULL, 'Create Purchase Order'), ('e2', 'Create Purchase Order'), ('e3', 'Other'),
            ('e4', 'Create Purchase Order'), ('e5', 'Create Purchase Order');
        INSERT INTO event_CreatePurchaseOrder VALUES
            ('e9', '2022-01-09 15:00', 'Luigi', 1, 12, NULL),
            ('e4', '2022-01-09 16:00', x'00', 'maybe', 13, NULL),
            ('e5', '2022-01-09 17:00', 'Peach', 1, 14, NULL);
        INSERT INTO object VALUES (NULL, 'Invoice');
        INSERT INTO object_Invoice VALUES ('R9', '2022-01-09 15:00', NULL);
        INSERT INTO object_PurchaseOrder VALUES
            ('R1', '2022-01-09 15:00', 'Pigs', 1, NULL), ('PO1', 5, 'Pigs', 1, NULL),
            ('PO1', 'soon', 'Pigs', 1, NULL);
        INSERT INTO event_object VALUES ('e4', NULL, 'q'), ('e5', 'PO1', x'00'), ('e5', 'PO1', 'q');"
    );
    let (ocel, report) = skipping(&sql);
    let syntax = "2 NULL IDs, e2 without a row, e3, e9, a blob, R9, R1, 5 as time, 2 links";
    assert_eq!(
        counts(&report),
        [(Issue::Syntax, 11), (Issue::ValueType, 1), (Issue::Time, 2)],
        "{syntax}"
    );
    let events: Vec<_> = ocel.events().map(|e| e.id()).collect();
    assert_eq!(events, ["e1", "e4", "e5"], "e2 does not take the row of e4");
    let costs = ["e4", "e5"].map(|id| ocel.event(id).unwrap().value("cost").unwrap());
    assert_eq!(costs, [Some(Value::Float(13.0)), Some(Value::Float(14.0))]);
    let history = ocel.object("PO1").unwrap().history("po_product").unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(ocel.event("e5").unwrap().links().len(), 1);
}

#[test]
fn missing_tables_of_types_and_relationships_are_skipped() {
    let sql = EXAMPLE
        .replace("object_object", "other_table")
        .replace("CREATE TABLE object_Invoice", "CREATE TABLE object_Bill");
    let (ocel, report) = skipping(&sql);
    assert_eq!(report.count(Issue::Syntax), 2);
    assert_eq!(ocel.objects().len(), 2);
    assert_eq!(ocel.event("e1").unwrap().links().len(), 2);

    let (_dir, path) = database(
        &EXAMPLE
            .replace("CREATE TABLE event (", "CREATE TABLE evnt (")
            .replace("INTO event VALUES", "INTO evnt VALUES"),
    );
    let result = OCEL::importer().skip_invalid(true).import(&path);
    assert_eq!(result.err().and_then(|e| e.issue()), Some(Issue::Syntax));
}

/// The rows of a repeated ID cannot get mixed up with those of the first.
#[test]
fn repeated_ids_are_found_in_every_table() {
    let loose = EXAMPLE.replace("ocel_id TEXT PRIMARY KEY", "ocel_id TEXT");
    let row = "INSERT INTO event_CreatePurchaseOrder VALUES
        ('e1', '2022-01-10 15:00', 'Luigi', 1, 13, NULL);";
    let event = "INSERT INTO event VALUES ('e1', 'Create Purchase Order');";
    let after = "INSERT INTO event VALUES ('e2', 'Create Purchase Order');
        INSERT INTO event_CreatePurchaseOrder VALUES
        ('e2', '2022-01-11 15:00', 'Peach', 1, 14, NULL);";
    for (sql, count) in [
        (format!("{loose} {row}"), 1),
        (format!("{loose} {event}"), 1),
        (format!("{loose} {row} {event} {after}"), 2),
    ] {
        assert_eq!(rejected(&sql), Issue::DuplicateId, "{sql}");
        let (ocel, report) = skipping(&sql);
        assert_eq!(counts(&report), [(Issue::DuplicateId, count)], "{sql}");
        let creator = ocel.event("e1").unwrap().value("po_creator").unwrap();
        assert_eq!(creator, Some(Value::String("Mario")));
    }
    let object = format!(
        "{loose} INSERT INTO object VALUES ('R1', 'Purchase Order');
        INSERT INTO object_PurchaseOrder VALUES ('R1', '2022-01-09 15:00', 'Pigs', 1, NULL);"
    );
    assert_eq!(rejected(&object), Issue::DuplicateId);
    let (ocel, report) = skipping(&object);
    let expected = [(Issue::Syntax, 1), (Issue::DuplicateId, 1)];
    assert_eq!(counts(&report), expected);
    assert_eq!(ocel.object("R1").unwrap().otype().name(), "Invoice");
}
