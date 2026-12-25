//! The XML reader. The rules are shared with JSON (tests/import_json.rs);
//! these tests cover what is particular to XML syntax.

use std::fs;
use std::path::PathBuf;

use oceldb::io::import::{ImportError, Issue, Report};
use oceldb::{EffectiveTime, OCEL, Value};
use tempfile::TempDir;

fn file(xml: &str) -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.xml");
    fs::write(&path, xml).unwrap();
    (dir, path)
}

fn import(xml: &str) -> Result<(OCEL, Report), ImportError> {
    let (_dir, path) = file(xml);
    OCEL::importer().import(&path)
}

fn rejected(xml: &str) -> Issue {
    match import(xml) {
        Err(error) => error.issue().unwrap_or_else(|| panic!("{error}")),
        Ok(_) => panic!("accepted"),
    }
}

const TYPES: &str = r#"
  <object-types>
    <object-type name="PurchaseOrder"><attributes>
      <attribute name="po_quantity" type="integer"/>
    </attributes></object-type>
    <object-type name="Invoice"><attributes/></object-type>
  </object-types>
  <event-types>
    <event-type name="Create Purchase Order"><attributes>
      <attribute name="po_creator" type="string"/>
    </attributes></event-type>
  </event-types>"#;

const RECORDS: &str = r#"
  <objects>
    <object id="PO1" type="PurchaseOrder">
      <attributes>
        <attribute name="po_quantity" time="1970-01-01T00:00:00Z">500</attribute>
        <attribute name="po_quantity" time="2022-01-13T12:00:00Z">600</attribute>
      </attributes>
      <objects><object object-id="R1" qualifier="billed by"/></objects>
    </object>
    <object id="R1" type="Invoice"/>
  </objects>
  <events>
    <event id="e1" type="Create Purchase Order" time="2022-01-09T15:00:00Z">
      <attributes>
        <attribute name="po_creator"><!-- a comment -->Mario &amp; <![CDATA[<Luigi>]]> &#x41;</attribute>
      </attributes>
      <objects>
        <relationship object-id="PO1" qualifier="PO"/>
        <relationship object-id="R1"/>
      </objects>
    </event>
  </events>"#;

fn log(parts: &[&str]) -> String {
    format!("<?xml version=\"1.0\"?>\n<log>{}\n</log>\n", parts.concat())
}

#[test]
fn the_example_is_imported() {
    let (ocel, report) = import(&log(&[TYPES, RECORDS])).unwrap();
    assert_eq!(report.warnings(), []);
    let e1 = ocel.event("e1").unwrap();
    let creator = Value::String("Mario & <Luigi> A");
    assert_eq!(e1.value("po_creator").unwrap(), Some(creator));
    let links: Vec<_> = e1
        .links()
        .map(|l| (l.object().id(), l.qualifier()))
        .collect();
    assert_eq!(links, [("PO1", Some("PO")), ("R1", None)]);
    let po1 = ocel.object("PO1").unwrap();
    let history: Vec<_> = po1.history("po_quantity").unwrap().collect();
    assert_eq!(history[0], (EffectiveTime::Initial, Value::Integer(500)));
    assert_eq!(history[1].1, Value::Integer(600));
    let targets: Vec<_> = po1
        .relations(oceldb::Direction::Outgoing)
        .map(|r| (r.target().id(), r.qualifier()))
        .collect();
    assert_eq!(
        targets,
        [("R1", Some("billed by"))],
        "the schema's <object> form"
    );
}

#[test]
fn records_before_types_are_read_in_a_second_pass() {
    let (ocel, report) = import(&log(&[RECORDS, TYPES])).unwrap();
    assert_eq!(report.warnings(), []);
    assert_eq!(ocel.event("e1").unwrap().values().count(), 1);
}

#[test]
fn every_order_of_the_sections_gives_the_same_log() {
    let (object_types, event_types) = TYPES.split_at(TYPES.find("<event-types>").unwrap());
    let (objects, events) = RECORDS.split_at(RECORDS.find("<events>").unwrap());
    let out = tempfile::tempdir().unwrap();
    let mut exports = vec![];
    for order in 0..24 {
        // Each number below 24 takes the sections in another order.
        let mut rest = vec![object_types, event_types, objects, events];
        let picks = [order / 6, order / 2 % 3, order % 2, 0];
        let xml = log(&picks.map(|i| rest.remove(i)));
        let (ocel, report) = import(&xml).unwrap();
        assert_eq!(report.warnings(), [], "{xml}");
        let path = out.path().join("log.xml");
        ocel.export(&path).unwrap();
        exports.push(fs::read_to_string(&path).unwrap());
        assert_eq!(exports[order], exports[0], "{xml}");
    }
}

#[test]
fn unknown_elements_warn_and_are_skipped() {
    let extra = "<extensions><anything deep=\"1\"><x/></anything></extensions>";
    let (ocel, report) = import(&log(&[TYPES, extra, RECORDS])).unwrap();
    assert_eq!(report.count(Issue::UnknownContent), 1);
    assert_eq!(ocel.events().len(), 1);
}

#[test]
fn broken_xml_is_a_syntax_error() {
    let cases = [
        String::new(),
        "<log>".to_owned(),
        "<root></root>".to_owned(),
        log(&[TYPES, "<events><event id=\"e1\" type=\"x\"/></events>"]),
        log(&[
            TYPES,
            "<events><event id=\"e1\" type=\"x\" time=\"2022-01-09T15:00:00Z\"></evnt></events>",
        ]),
        log(&[TYPES, RECORDS]) + "<log/>",
        log(&[TYPES, RECORDS]).replace("&amp;", "&unknown;"),
    ];
    for xml in cases {
        assert_eq!(rejected(&xml), Issue::Syntax, "{xml}");
    }
}

#[test]
fn the_shared_rules_apply() {
    let undeclared = RECORDS.replace("name=\"po_creator\"", "name=\"other\"");
    assert_eq!(
        rejected(&log(&[TYPES, &undeclared])),
        Issue::UndeclaredAttribute
    );
    let dangling = RECORDS.replace("object-id=\"PO1\"", "object-id=\"PO9\"");
    assert_eq!(
        rejected(&log(&[TYPES, &dangling])),
        Issue::DanglingReference
    );
    let bad = RECORDS.replace(">600<", ">many<");
    assert_eq!(rejected(&log(&[TYPES, &bad])), Issue::ValueType);
}

fn skipping(xml: &str) -> (OCEL, Report) {
    let (_dir, path) = file(xml);
    let importer = OCEL::importer().skip_invalid(true);
    importer
        .import(&path)
        .unwrap_or_else(|e| panic!("{e}: {xml}"))
}

#[test]
fn invalid_elements_are_skipped() {
    let records = RECORDS
        .replace(
            "<objects>\n    <object id",
            "<objects>stray\n    <object id",
        )
        .replace("<events>", "<events><event id=\"e0\"><objects/></event>")
        .replace(">500<", "><b>5<i/></b>00<")
        .replace(
            "<relationship object-id=\"R1\"/>",
            "<relationship/><relationship object-id=\"R9\"/><relationship object-id=\"R1\"/>",
        );
    let types = TYPES.replace(
        "<attribute name=\"po_creator\" type=\"string\"/>",
        "<attribute name=\"po_creator\" type=\"string\"/><attribute name=\"x\"><y/></attribute>",
    );
    // Text between the sections is seen by both passes, but counted once.
    for parts in [[&*types, "text", &records], [&*records, "text", &types]] {
        let (ocel, report) = skipping(&log(&parts));
        assert_eq!(report.count(Issue::Syntax), 6, "{report:?}");
        assert_eq!(report.count(Issue::DanglingReference), 1);
        assert_eq!(report.warnings().len(), 2);
        let po1 = ocel.object("PO1").unwrap();
        let history: Vec<_> = po1.history("po_quantity").unwrap().map(|h| h.1).collect();
        assert_eq!(history, [Value::Integer(600)]);
        assert_eq!(ocel.events().len(), 1);
        assert_eq!(ocel.event("e1").unwrap().links().len(), 2);
    }
}

#[test]
fn broken_xml_is_rejected_also_if_invalid_parts_are_skipped() {
    let whole = log(&[TYPES, RECORDS]);
    let cases = [
        whole.replace("</log>", ""),
        whole.replace("</event>", "</evnt>"),
        whole.replace("&amp;", "&unknown;"),
        whole.replace("log>", "root>"),
    ];
    for xml in cases {
        let (_dir, path) = file(&xml);
        let result = OCEL::importer().skip_invalid(true).import(&path);
        assert_eq!(result.err().and_then(|e| e.issue()), Some(Issue::Syntax));
    }
}

#[test]
fn a_skipped_record_takes_its_content_along() {
    let records = RECORDS.replace("time=\"2022-01-09T15:00:00Z\"", "time=\"never\"");
    let twice = records.replace(
        "<object id=\"R1\" type=\"Invoice\"/>",
        "<object id=\"PO1\" type=\"Invoice\"><objects><object object-id=\"R9\"/></objects></object>
         <object id=\"R1\" type=\"Invoice\"/>",
    );
    let (ocel, report) = skipping(&log(&[TYPES, &twice]));
    let warnings: Vec<_> = report
        .warnings()
        .iter()
        .map(|w| (w.issue, w.count))
        .collect();
    assert_eq!(warnings, [(Issue::DuplicateId, 1), (Issue::Time, 1)]);
    assert_eq!((ocel.events().len(), ocel.objects().len()), (0, 2));
}

/// The P2P log on Zenodo (record 8412920) has them.
#[test]
fn relationships_can_be_called_relobj() {
    let records = RECORDS.replace("<relationship ", "<relobj ");
    let (ocel, report) = import(&log(&[TYPES, &records])).unwrap();
    assert_eq!(report.warnings(), []);
    assert_eq!(ocel.event("e1").unwrap().links().len(), 2);
}
