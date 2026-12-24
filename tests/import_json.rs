//! The JSON importer against the rules of docs/api.md.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use oceldb::io::import::{ImportError, Importer, Issue, Report};
use oceldb::{Direction, EffectiveTime, OCEL, Timestamp, Value};
use tempfile::TempDir;

/// Writes `json` to a file in a fresh directory.
fn file(json: &str) -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.json");
    fs::write(&path, json).unwrap();
    (dir, path)
}

fn import(json: &str) -> Result<(OCEL, Report), ImportError> {
    let (_dir, path) = file(json);
    OCEL::importer().import(&path)
}

fn rejected(json: &str) -> Issue {
    match import(json) {
        Err(error) => error.issue().unwrap_or_else(|| panic!("{error}")),
        Ok(_) => panic!("accepted"),
    }
}

fn t(text: &str) -> Timestamp {
    let micros = match text {
        "2022-01-09T15:00:00Z" => 1_641_740_400_000_000,
        "2022-01-13T12:00:00Z" => 1_642_075_200_000_000,
        _ => unreachable!(),
    };
    Timestamp::from_unix_micros(micros)
}

/// A log in the style of the specification's example.
const ORDERS: &str = r#"{
  "objectTypes": [
    { "name": "PurchaseOrder", "attributes": [
        { "name": "po_product", "type": "string" },
        { "name": "po_quantity", "type": "integer" } ] },
    { "name": "Invoice", "attributes": [] }
  ],
  "eventTypes": [
    { "name": "Create Purchase Order", "attributes": [
        { "name": "po_creator", "type": "string" },
        { "name": "urgent", "type": "boolean" },
        { "name": "cost", "type": "float" } ] },
    { "name": "Never Happens", "attributes": [] }
  ],
  "objects": [
    { "id": "PO1", "type": "PurchaseOrder",
      "attributes": [
        { "name": "po_product", "time": "1970-01-01T00:00:00Z", "value": "Cows" },
        { "name": "po_quantity", "time": "1970-01-01T00:00:00Z", "value": "500" },
        { "name": "po_quantity", "time": "2022-01-13T12:00:00Z", "value": 600 } ],
      "relationships": [ { "objectId": "R1", "qualifier": "billed by" } ] },
    { "id": "R1", "type": "Invoice" }
  ],
  "events": [
    { "id": "e1", "type": "Create Purchase Order", "time": "2022-01-09T15:00:00Z",
      "attributes": [
        { "name": "po_creator", "value": "Mario" },
        { "name": "urgent", "value": "true" },
        { "name": "cost", "value": 12 } ],
      "relationships": [
        { "objectId": "PO1", "qualifier": "PO" },
        { "objectId": "R1" } ] }
  ]
}"#;

#[test]
fn the_example_is_imported() {
    let (ocel, report) = import(ORDERS).unwrap();
    assert_eq!(report.warnings(), []);
    assert_eq!(ocel.activities().len(), 2, "declared activities survive");

    let e1 = ocel.event("e1").unwrap();
    assert_eq!(e1.time(), t("2022-01-09T15:00:00Z"));
    assert_eq!(
        e1.value("po_creator").unwrap(),
        Some(Value::String("Mario"))
    );
    assert_eq!(e1.value("urgent").unwrap(), Some(Value::Boolean(true)));
    assert_eq!(e1.value("cost").unwrap(), Some(Value::Float(12.0)));
    let links: Vec<_> = e1
        .links()
        .map(|l| (l.object().id(), l.qualifier()))
        .collect();
    assert_eq!(links, [("PO1", Some("PO")), ("R1", None)]);

    let po1 = ocel.object("PO1").unwrap();
    let history: Vec<_> = po1.history("po_quantity").unwrap().collect();
    assert_eq!(
        history,
        [
            (EffectiveTime::Initial, Value::Integer(500)),
            (
                EffectiveTime::At(t("2022-01-13T12:00:00Z")),
                Value::Integer(600)
            ),
        ]
    );
    let r = po1.relations(Direction::Outgoing).next().unwrap();
    assert_eq!((r.target().id(), r.qualifier()), ("R1", Some("billed by")));
}

#[test]
fn records_before_types_give_the_same_store() {
    let reordered = r#"{
      "events": [ { "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z",
                    "attributes": [ { "name": "n", "value": 1 } ] } ],
      "eventTypes": [ { "name": "A", "attributes": [ { "name": "n", "type": "integer" } ] } ],
      "objectTypes": []
    }"#;
    let ordered = r#"{
      "eventTypes": [ { "name": "A", "attributes": [ { "name": "n", "type": "integer" } ] } ],
      "objectTypes": [],
      "events": [ { "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z",
                    "attributes": [ { "name": "n", "value": 1 } ] } ]
    }"#;
    let out = tempfile::tempdir().unwrap();
    let mut stores = vec![];
    for (i, json) in [reordered, ordered].into_iter().enumerate() {
        let (_dir, path) = file(json);
        let dir = out.path().join(i.to_string());
        let (_, report) = OCEL::importer().import_to(&path, &dir).unwrap();
        assert_eq!(report.warnings(), []);
        stores.push(dir);
    }
    for entry in walk(&stores[0]) {
        let other = stores[1].join(entry.strip_prefix(&stores[0]).unwrap());
        assert_eq!(
            fs::read(&entry).unwrap(),
            fs::read(other).unwrap(),
            "{entry:?}"
        );
    }
}

#[test]
fn every_order_of_the_lists_gives_the_same_store() {
    let lists = [
        r#""eventTypes": [ { "name": "A", "attributes": [ { "name": "n", "type": "integer" } ] } ]"#,
        r#""objectTypes": [ { "name": "T", "attributes": [ { "name": "s", "type": "string" } ] } ]"#,
        r#""events": [ { "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z",
                         "attributes": [ { "name": "n", "value": 1 } ],
                         "relationships": [ { "objectId": "o1", "qualifier": "q" } ] } ]"#,
        r#""objects": [ { "id": "o1", "type": "T",
                          "relationships": [ { "objectId": "o1", "qualifier": "r" } ] } ]"#,
    ];
    let out = tempfile::tempdir().unwrap();
    let mut stores = vec![];
    for order in 0..24 {
        // Each number below 24 takes the lists in another order.
        let mut rest = lists.to_vec();
        let picks = [order / 6, order / 2 % 3, order % 2, 0];
        let json = picks.map(|i| rest.remove(i)).join(",");
        let (_dir, path) = file(&format!("{{ {json} }}"));
        let dir = out.path().join(order.to_string());
        let (_, report) = OCEL::importer().import_to(&path, &dir).unwrap();
        assert_eq!(report.warnings(), [], "{json}");
        let files = walk(&dir).into_iter().map(|path| {
            let name = path.strip_prefix(&dir).unwrap().to_owned();
            (name, fs::read(path).unwrap())
        });
        stores.push(files.collect::<BTreeMap<_, _>>());
        assert_eq!(stores[order], stores[0], "{json}");
    }
}

fn walk(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut files = vec![];
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(walk(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// A log with one event type `A` (attribute `n: integer`), one object
/// type `T` (attribute `s: string`), object `o1`, and the given events.
fn with_events(events: &str) -> String {
    format!(
        r#"{{
      "eventTypes": [ {{ "name": "A", "attributes": [ {{ "name": "n", "type": "integer" }} ] }} ],
      "objectTypes": [ {{ "name": "T", "attributes": [ {{ "name": "s", "type": "string" }} ] }} ],
      "objects": [ {{ "id": "o1", "type": "T" }} ],
      "events": [ {events} ]
    }}"#
    )
}

#[test]
fn identity_and_structure_problems_reject() {
    let e = |extra: &str| {
        with_events(&format!(
            r#"{{ "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z" {extra} }}"#
        ))
    };
    let cases = [
        (
            e(r#", "attributes": [ { "name": "m", "value": 1 } ]"#),
            Issue::UndeclaredAttribute,
        ),
        (
            e(r#", "attributes": [ { "name": "n", "value": "x" } ]"#),
            Issue::ValueType,
        ),
        (
            e(r#", "attributes": [ { "name": "n", "value": 1.5 } ]"#),
            Issue::ValueType,
        ),
        (
            e(r#", "attributes": [ { "name": "n", "value": 1 }, { "name": "n", "value": 2 } ]"#),
            Issue::DuplicateEventValue,
        ),
        (
            e(r#", "relationships": [ { "objectId": "nope" } ]"#),
            Issue::DanglingReference,
        ),
        (
            with_events(
                r#"{ "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z" },
                   { "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z" }"#,
            ),
            Issue::DuplicateId,
        ),
        (
            with_events(r#"{ "id": "e1", "type": "A", "time": "yesterday" }"#),
            Issue::Time,
        ),
        (with_events(r#"{ "id": "e1", "type": "A" }"#), Issue::Syntax),
        (
            with_events(r#"{ "id": "e1", "type": "A", "time": "#),
            Issue::Syntax,
        ),
    ];
    for (json, issue) in cases {
        assert_eq!(rejected(&json), issue, "{json}");
    }
}

#[test]
fn bad_declarations_reject() {
    let conflicting = r#"{ "eventTypes": [ { "name": "A", "attributes": [
        { "name": "n", "type": "integer" }, { "name": "n", "type": "string" } ] } ] }"#;
    assert_eq!(rejected(conflicting), Issue::ConflictingDeclaration);
    let unknown = r#"{ "eventTypes": [ { "name": "A", "attributes": [
        { "name": "n", "type": "decimal" } ] } ] }"#;
    assert_eq!(rejected(unknown), Issue::UnknownDataType);
}

#[test]
fn completions_warn_and_are_counted() {
    let json = r#"{
      "eventTypes": [ { "name": "A", "attributes": [] }, { "name": "A", "attributes": [] } ],
      "objectTypes": [],
      "extra": 1,
      "events": [
        { "id": "e1", "type": "B", "time": "2022-01-09 15:00" },
        { "id": "e2", "type": "B", "time": "2022-01-09 15:00:00.0000001Z" },
        { "id": "e3", "type": "A", "time": "2022-01-09T16:00" }
      ]
    }"#;
    let (ocel, report) = import(json).unwrap();
    assert_eq!(ocel.events().len(), 3);
    assert_eq!(report.count(Issue::UndeclaredType), 1);
    assert_eq!(report.count(Issue::LocalTime), 2);
    assert_eq!(report.count(Issue::SubMicrosecond), 1);
    assert_eq!(report.count(Issue::DuplicateDeclaration), 1);
    assert_eq!(report.count(Issue::UnknownContent), 1);
    assert!(report.warnings().iter().all(|w| !w.issue.rejects()));
}

#[test]
fn many_warnings_keep_few_examples() {
    let events: Vec<_> = (0..100)
        .map(|i| format!(r#"{{ "id": "e{i}", "type": "A", "time": "2022-01-09 15:00" }}"#))
        .collect();
    let (_, report) = import(&with_events(&events.join(","))).unwrap();
    let warning = &report.warnings()[0];
    assert_eq!((warning.issue, warning.count), (Issue::LocalTime, 100));
    assert_eq!(warning.examples.len(), 3);
}

#[test]
fn values_by_declared_type_and_null() {
    let json = with_events(
        r#"{ "id": "e1", "type": "A", "time": "2022-01-09T15:00:00Z",
             "attributes": [ { "name": "n", "value": null } ] },
           { "id": "e2", "type": "A", "time": "2022-01-09T15:00:00Z",
             "attributes": [ { "name": "n", "value": 3.0 } ] }"#,
    );
    let (ocel, _) = import(&json).unwrap();
    assert_eq!(ocel.event("e1").unwrap().value("n").unwrap(), None);
    assert_eq!(
        ocel.event("e2").unwrap().value("n").unwrap(),
        Some(Value::Integer(3))
    );
}

#[test]
fn the_epoch_rule_can_be_turned_off() {
    let json = r#"{ "objectTypes": [ { "name": "T", "attributes": [ { "name": "s", "type": "string" } ] } ],
      "objects": [ { "id": "o1", "type": "T", "attributes": [
        { "name": "s", "time": "1970-01-01T00:00:00Z", "value": "a" },
        { "name": "s", "value": "b" } ] } ], "eventTypes": [] }"#;
    let (_dir, path) = file(json);
    let at = |importer: Importer| -> Vec<EffectiveTime> {
        let (ocel, _) = importer.import(&path).unwrap();
        let o1 = ocel.object("o1").unwrap();
        o1.history("s").unwrap().map(|(at, _)| at).collect()
    };
    let initial = EffectiveTime::Initial;
    assert_eq!(at(OCEL::importer()), [initial, initial]);
    let epoch = EffectiveTime::At(Timestamp::from_unix_micros(0));
    assert_eq!(
        at(OCEL::importer().epoch_is_initial(false)),
        [initial, epoch]
    );
}

#[test]
fn unknown_extensions_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.csv");
    fs::write(&path, "").unwrap();
    let result = OCEL::importer().import(&path);
    assert!(matches!(result, Err(ImportError::UnknownFormat(_))));
    assert!(matches!(
        OCEL::read(&path),
        Err(ImportError::UnknownFormat(_))
    ));
}

#[test]
fn read_preserves_validation_and_io_errors() {
    let (_dir, path) = file(&with_events(r#"{ "id": "e1", "type": "A", "time": "x" }"#));
    let error = OCEL::read(&path).unwrap_err();
    assert_eq!(error.issue(), Some(Issue::Time));

    let missing = path.with_file_name("missing.json");
    assert!(matches!(OCEL::read(missing), Err(ImportError::Io(_))));
}

#[test]
fn a_rejected_log_writes_nothing() {
    let (_dir, path) = file(&with_events(r#"{ "id": "e1", "type": "A", "time": "x" }"#));
    let out = tempfile::tempdir().unwrap();
    let target = out.path().join("store");
    assert!(OCEL::importer().import_to(&path, &target).is_err());
    assert!(!target.exists());
}

#[test]
fn a_small_memory_limit_gives_the_same_store() {
    let events: Vec<_> = (0..20_000)
        .map(|i| {
            format!(
                r#"{{ "id": "e{i}", "type": "A", "time": "2022-01-09T15:{:02}:00Z",
                     "attributes": [ {{ "name": "n", "value": {i} }} ],
                     "relationships": [ {{ "objectId": "o1", "qualifier": "q{}" }} ] }}"#,
                i % 60,
                i % 7
            )
        })
        .collect();
    let (_dir, path) = file(&with_events(&events.join(",")));
    assert!(fs::metadata(&path).unwrap().len() > 3 << 20);
    let out = tempfile::tempdir().unwrap();
    let (small, large) = (out.path().join("small"), out.path().join("large"));
    OCEL::importer()
        .memory_limit(1 << 20)
        .import_to(&path, &small)
        .unwrap();
    OCEL::importer().import_to(&path, &large).unwrap();
    for entry in walk(&small) {
        let other = large.join(entry.strip_prefix(&small).unwrap());
        assert_eq!(
            fs::read(&entry).unwrap(),
            fs::read(other).unwrap(),
            "{entry:?}"
        );
    }
}

/// The builder keeps the links of one event to find repeated ones.
#[test]
fn an_event_with_many_links_is_read_beside_others() {
    let link = |o: usize| format!(r#"{{ "objectId": "x{o}" }}"#);
    let event = |id: &str, links: Vec<String>| {
        format!(
            r#"{{ "id": "{id}", "type": "A", "time": "2022-01-09T15:00:00Z",
                 "relationships": [ {} ] }}"#,
            links.join(",")
        )
    };
    let objects: Vec<_> = (0..5_000)
        .map(|o| format!(r#"{{ "id": "x{o}", "type": "T" }}"#))
        .collect();
    let json = format!(
        r#"{{ "eventTypes": [ {{ "name": "A" }} ], "objectTypes": [ {{ "name": "T" }} ],
             "objects": [ {} ], "events": [ {} ] }}"#,
        objects.join(","),
        [
            event("before", vec![link(1), link(1)]),
            event("big", (0..5_000).chain([7]).map(link).collect()),
            event("same", vec![link(7)]),
            event("after", vec![link(7), link(8), link(7)]),
        ]
        .join(",")
    );
    let (ocel, report) = import(&json).unwrap();
    assert_eq!(report.count(Issue::DuplicateRelationship), 3);
    let links = |id| ocel.event(id).unwrap().links().count();
    assert_eq!(
        ["before", "big", "same", "after"].map(links),
        [2, 5_001, 1, 3]
    );
    let big: Vec<_> = ocel.event("big").unwrap().links().collect();
    assert_eq!(big[4_999].object().id(), "x4999");
    assert_eq!(ocel.object("x7").unwrap().links().count(), 5);
}

#[test]
fn what_the_model_allows_but_the_specification_does_not_is_reported() {
    let json = r#"{
      "eventTypes": [ { "name": "A", "attributes": [] } ],
      "objectTypes": [ { "name": "T", "attributes": [ { "name": "s", "type": "string" } ] } ],
      "objects": [
        { "id": "x1", "type": "T",
          "attributes": [
            { "name": "s", "time": "2022-01-09T15:00:00Z", "value": "a" },
            { "name": "s", "time": "2022-01-09T15:00:00Z", "value": "a" },
            { "name": "s", "time": "2022-01-09T15:00:00Z", "value": "b" },
            { "name": "s", "value": "c" }, { "name": "s", "value": "d" } ],
          "relationships": [ { "objectId": "o2" }, { "objectId": "o2" },
                             { "objectId": "o2", "qualifier": "other" } ] },
        { "id": "o2", "type": "T" }
      ],
      "events": [
        { "id": "x1", "type": "A", "time": "2022-01-09T15:00:00Z",
          "relationships": [ { "objectId": "o2", "qualifier": "q" },
                             { "objectId": "o2", "qualifier": "q" },
                             { "objectId": "o2", "qualifier": "q" } ] }
      ]
    }"#;
    let (ocel, report) = import(json).unwrap();
    assert_eq!(report.count(Issue::SharedId), 1);
    assert_eq!(
        report.count(Issue::DuplicateRelationship),
        3,
        "2 link repeats, 1 relation"
    );
    assert_eq!(
        report.count(Issue::SameTimeConflict),
        2,
        "a to b, and c to d initially"
    );
    let w = report
        .warnings()
        .iter()
        .find(|w| w.issue == Issue::SameTimeConflict)
        .unwrap();
    assert!(
        w.examples[0].contains("\"x1\"") && w.examples[0].contains("\"s\""),
        "{w:?}"
    );
    // Everything is kept.
    assert_eq!(ocel.event("x1").unwrap().links().len(), 3);
    assert_eq!(ocel.object("x1").unwrap().history("s").unwrap().len(), 5);
}
