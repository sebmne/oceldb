//! Case-centric XES logs, imported as object-centric ones. The rules for
//! values and times are shared with JSON (tests/import_json.rs).
#![cfg(feature = "xml")]

use std::fs;

use oceldb::io::import::{ImportError, Issue, Report};
use oceldb::{DataType, EffectiveTime, OCEL, Value};

fn import(content: &str) -> Result<(OCEL, Report), ImportError> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.XES");
    let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<log>{content}</log>\n");
    fs::write(&path, xml).unwrap();
    OCEL::importer().import(&path)
}

fn rejected(content: &str) -> Issue {
    match import(content) {
        Err(error) => error.issue().unwrap_or_else(|| panic!("{error}")),
        Ok(_) => panic!("accepted: {content}"),
    }
}

/// An event with more attributes after its name and time.
fn event(name: &str, minute: u32, more: &str) -> String {
    format!(
        "<event><string key=\"concept:name\" value=\"{name}\"/>\
         <date key=\"time:timestamp\" value=\"2024-01-09T15:{minute:02}:00.000+01:00\"/>\
         {more}</event>"
    )
}

/// A trace with this name.
fn trace(name: &str, content: &str) -> String {
    format!("<trace><string key=\"concept:name\" value=\"{name}\"/>{content}</trace>")
}

fn warnings(report: &Report) -> Vec<(Issue, u64)> {
    report
        .warnings()
        .iter()
        .map(|w| (w.issue, w.count))
        .collect()
}

/// The linked objects with their types and qualifiers.
fn links<'a>(ocel: &'a OCEL, event: &str) -> Vec<(&'a str, &'a str, Option<&'a str>)> {
    let links = ocel.event(event).unwrap().links();
    links
        .map(|l| (l.object().id(), l.object().otype().name(), l.qualifier()))
        .collect()
}

const DESCRIPTIONS: &str = r#"
  <extension name="Concept" prefix="concept" uri="http://www.xes-standard.org/concept.xesext"/>
  <global scope="event"><string key="concept:name" value="UNKNOWN"/></global>
  <classifier name="Activity" keys="concept:name lifecycle:transition"/>"#;

#[test]
fn cases_and_resources_become_objects() {
    let first = event(
        "register",
        1,
        r#"<string key="org:resource" value="Ana"/>
           <string key="org:role" value="clerk"/>
           <string key="org:group" value=""/>
           <string key="lifecycle:transition" value="complete"/>
           <float key="cost:total" value="2.5"/>"#,
    );
    let second = event("decide", 2, r#"<string key="org:resource" value="Ana"/>"#);
    let content = format!(
        r#"<int key="amount" value="5000"/><boolean key="new" value="true"/>
           <date key="due" value="2024-02-01T00:00:00Z"/>{first}{second}"#
    );
    let log = format!("{DESCRIPTIONS}{}", trace("7", &content));
    let (ocel, report) = import(&log).unwrap();
    assert_eq!(report.warnings(), []);

    let types: Vec<_> = ocel.otypes().map(|t| t.name()).collect();
    assert_eq!(types, ["case", "resource", "role"], "nobody has a group");
    let case = ocel.object("7").unwrap();
    let values: Vec<_> = case
        .otype()
        .fields()
        .map(|f| (f.name(), case.history(f).unwrap().collect::<Vec<_>>()))
        .collect();
    let initial = |value| vec![(EffectiveTime::Initial, value)];
    assert_eq!(values[0], ("concept:name", initial(Value::String("7"))));
    assert_eq!(values[1], ("amount", initial(Value::Integer(5000))));
    assert_eq!(values[2], ("new", initial(Value::Boolean(true))));
    assert_eq!(values[3].0, "due");
    assert_eq!(values.len(), 4);

    assert_eq!(
        links(&ocel, "register_1"),
        [
            ("7", "case", Some("case")),
            ("resource:Ana", "resource", Some("resource")),
            ("role:clerk", "role", Some("role")),
        ]
    );
    let ana = ocel.object("resource:Ana").unwrap();
    assert_eq!(ana.links().len(), 2, "one object for both events");
    let name = ana.history("concept:name").unwrap().next();
    assert_eq!(name, Some((EffectiveTime::Initial, Value::String("Ana"))));

    let e1 = ocel.event("register_1").unwrap();
    assert_eq!(e1.activity().name(), "register");
    assert_eq!(e1.time().to_string(), "2024-01-09T14:01:00Z");
    let fields: Vec<_> = e1.values().map(|(f, v)| (f.name(), v)).collect();
    assert_eq!(
        fields,
        [
            ("lifecycle:transition", Value::String("complete")),
            ("cost:total", Value::Float(2.5)),
        ]
    );
}

#[test]
fn every_case_gets_an_id_of_its_own() {
    let one = |resource: &str| {
        let resource = format!("<string key=\"org:resource\" value=\"{resource}\"/>");
        event("a", 1, &resource)
    };
    let log = [
        trace("1", &one("1")),
        trace("1", &one("2")),
        trace("resource:2", ""),
        "<trace/>".to_owned(),
        trace("1#2", ""),
        // The name may come after the events.
        format!(
            "<trace>{}<string key=\"concept:name\" value=\"late\"/></trace>",
            one("1")
        ),
        trace("1", ""),
    ];
    let (ocel, report) = import(&log.concat()).unwrap();
    let case = ocel.otype("case").unwrap();
    let ids: Vec<_> = case.objects().map(|o| o.id()).collect();
    let expected = ["1", "1#2", "resource:2", "case:4", "1#2#2", "late", "1#3"];
    assert_eq!(ids, expected);
    // The second, fourth, fifth and last case, and the resource `2`.
    assert_eq!(warnings(&report), [(Issue::GeneratedId, 5)]);
    let second = ocel.object("1#2").unwrap();
    let name = second.history("concept:name").unwrap().next().unwrap().1;
    assert_eq!(name, Value::String("1"));
    let object = |event| links(&ocel, event).iter().map(|l| l.0).collect::<Vec<_>>();
    assert_eq!(object("a_1"), ["1", "resource:1"]);
    assert_eq!(object("a_2"), ["1#2", "resource:2#2"]);
    assert_eq!(object("a_3"), ["late", "resource:1"]);
}

#[test]
fn an_attribute_gets_a_type_that_fits_all_values() {
    let log = [
        trace(
            "1",
            &event(
                "a",
                1,
                r#"<int key="x" value="1"/><int key="y" value="1"/>"#,
            ),
        ),
        trace(
            "2",
            &event(
                "a",
                2,
                r#"<float key="x" value="0.5"/><date key="y" value="2024-01-01"/>"#,
            ),
        ),
        trace("3", &event("b", 3, r#"<boolean key="x" value="true"/>"#)),
    ];
    let (ocel, report) = import(&log.concat()).unwrap();
    assert_eq!(warnings(&report), [(Issue::MixedType, 2)]);
    let value = |event, name: &str| ocel.event(event).unwrap().value(name).unwrap();
    assert_eq!(value("a_1", "x"), Some(Value::Float(1.0)));
    assert_eq!(value("a_1", "y"), Some(Value::String("1")));
    assert_eq!(value("a_2", "y"), Some(Value::String("2024-01-01")));
    // Another activity has its own attributes.
    assert_eq!(value("b_1", "x"), Some(Value::Boolean(true)));
}

#[test]
fn nested_attributes_keep_their_path_and_the_rest_is_reported() {
    let more = r#"
      <string key="a" value="1"><int key="b" value="2"><id key="c" value="3"/></int></string>
      <container key="box"><int key="b" value="4"/></container>
      <list key="drivers"><values><int key="d" value="5"/></values></list>
      <string key="org:resource" value="Ana"><int key="level" value="6"/></string>
      <string key="last" value="7"></string>"#;
    let log = format!(
        "<string key=\"concept:name\" value=\"my log\"/>{}<what/>",
        trace("1", &event("a", 1, more))
    );
    let (ocel, report) = import(&log).unwrap();
    let a = ocel.activity("a").unwrap();
    let fields: Vec<_> = a.fields().map(|f| (f.name(), f.data_type())).collect();
    assert_eq!(
        fields,
        [
            ("a", DataType::String),
            ("a/b", DataType::Integer),
            ("a/b/c", DataType::String),
            ("box/b", DataType::Integer),
            ("org:resource/level", DataType::Integer),
            ("last", DataType::String),
        ]
    );
    assert_eq!(
        warnings(&report),
        [(Issue::UnknownContent, 1), (Issue::UnsupportedContent, 2)]
    );
}

#[test]
fn ignored_parts_of_a_trace_do_not_repeat_its_case() {
    let parts = [
        (
            r#"<list key="l"><values/></list>"#,
            Some(Issue::UnsupportedContent),
        ),
        ("<what/>", Some(Issue::UnknownContent)),
        (r#"<container key="c"/>"#, None),
    ];
    for (part, issue) in parts {
        // Before and after the attributes and events that count.
        let content = format!(
            "{part}{}{part}<int key=\"n\" value=\"4\"/>",
            event("a", 1, "")
        );
        let (ocel, report) = import(&trace("1", &content)).unwrap();
        let expected: Vec<_> = issue.map(|issue| (issue, 2)).into_iter().collect();
        assert_eq!(warnings(&report), expected, "{part}");
        assert_eq!((ocel.objects().len(), ocel.events().len()), (1, 1));
        let n = ocel.object("1").unwrap().history("n").unwrap().next();
        assert_eq!(n, Some((EffectiveTime::Initial, Value::Integer(4))));
    }
}

#[test]
fn deep_nesting_ends_with_a_warning() {
    let depth = 100_000;
    let deep = "<int key=\"k\" value=\"1\">".repeat(depth) + &"</int>".repeat(depth);
    let (ocel, report) = import(&trace("1", &event("a", 1, &deep))).unwrap();
    assert_eq!(ocel.activity("a").unwrap().fields().len(), 16);
    assert_eq!(warnings(&report), [(Issue::UnsupportedContent, 1)]);
}

#[test]
fn events_are_ordered_by_time_and_need_no_case() {
    let log = trace("1", &(event("late", 9, "") + &event("early", 1, ""))) + &event("free", 5, "");
    let (ocel, report) = import(&log).unwrap();
    assert_eq!(report.warnings(), []);
    let events: Vec<_> = ocel
        .events()
        .map(|e| (e.id(), e.activity().name()))
        .collect();
    let expected = [("early_1", "early"), ("free_1", "free"), ("late_1", "late")];
    assert_eq!(events, expected);
    assert_eq!(links(&ocel, "free_1"), []);
}

#[test]
fn an_empty_or_prefixed_log_is_read() {
    let (ocel, report) = import("").unwrap();
    assert_eq!((ocel.events().len(), ocel.objects().len()), (0, 0));
    assert_eq!(report.warnings(), []);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.xes");
    let xml = "<x:log xmlns:x=\"http://www.xes-standard.org/\"><x:trace>\
               <x:string key=\"concept:name\" value=\"A &amp; B\"/></x:trace></x:log>";
    fs::write(&path, xml).unwrap();
    assert!(OCEL::read(&path).unwrap().object("A & B").is_some());
    // There is no way back to XES.
    let error = ocel.export(dir.path().join("out.xes")).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
}

#[test]
fn what_ocel_cannot_hold_is_rejected() {
    let name = r#"<string key="concept:name" value="a"/>"#;
    let time = r#"<date key="time:timestamp" value="2024-01-09T15:00:00Z"/>"#;
    let syntax = [
        format!("<trace><event>{name}</event></trace>"),
        format!("<trace><event>{time}</event></trace>"),
        trace("1", "<string value=\"no key\"/>"),
        trace("1", "<string key=\"no value\"/>"),
        "<trace>".to_owned(),
        "<trace>text</trace>".to_owned(),
    ];
    for log in syntax {
        assert_eq!(rejected(&log), Issue::Syntax, "{log}");
    }
    let twice = event("a", 1, time);
    assert_eq!(rejected(&twice), Issue::DuplicateEventValue);
    let twice = event("a", 1, &r#"<int key="x" value="1"/>"#.repeat(2));
    assert_eq!(rejected(&twice), Issue::DuplicateEventValue);
    let number = event("a", 1, r#"<int key="x" value="many"/>"#);
    assert_eq!(rejected(&number), Issue::ValueType);
    let when = format!("<event>{name}<date key=\"time:timestamp\" value=\"today\"/></event>");
    assert_eq!(rejected(&when), Issue::Time);
}

#[test]
fn event_ids_count_per_activity_and_never_clash() {
    let log = ["a", "a_1", "a", "a_1", "a_1_1"].map(|name| event(name, 1, ""));
    let (ocel, report) = import(&log.concat()).unwrap();
    assert_eq!(report.warnings(), []);
    let ids: Vec<_> = ocel.events().map(|e| e.id()).collect();
    assert_eq!(ids, ["a_1", "a_1_1", "a_2", "a_1_2", "a_1_1_1"]);
}

#[test]
fn the_case_type_can_be_named() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.xes");
    let ana = event("a", 1, "<string key=\"org:resource\" value=\"Ana\"/>");
    let log = trace("7", &ana) + "<trace/>";
    fs::write(&path, format!("<log>{log}</log>")).unwrap();

    let (ocel, _) = OCEL::importer().case_type("loan").import(&path).unwrap();
    let types: Vec<_> = ocel.otypes().map(|t| t.name()).collect();
    assert_eq!(types, ["loan", "resource"]);
    assert_eq!(links(&ocel, "a_1")[0], ("7", "loan", Some("loan")));
    assert!(ocel.object("loan:2").is_some());

    // A type that the log has anyway is shared.
    let (ocel, report) = OCEL::importer()
        .case_type("resource")
        .import(&path)
        .unwrap();
    assert_eq!(ocel.otype("resource").unwrap().objects().len(), 3);
    assert!(report.count(Issue::DuplicateDeclaration) > 0);
}

#[test]
fn invalid_parts_are_skipped() {
    let name = "<string key=\"concept:name\" value=\"again\"/>";
    let resource = "<string key=\"org:resource\" value=\"Ana\"/>";
    let log = trace(
        "7",
        &[
            "stray".to_owned(),
            event(
                "a",
                1,
                &format!("{name}{resource}<int key=\"n\" value=\"x\"/>"),
            ),
            event(
                "a",
                2,
                "<int key=\"n\"/><int value=\"3\"/><int key=\"n\" value=\"4\"/>",
            ),
            format!("<event>{name}</event>"),
            format!("<event><date key=\"time:timestamp\" value=\"{NOON}\"/></event>"),
            event("a", 3, resource).replace("2024-01-09T", "sometime "),
        ]
        .concat(),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log.xes");
    fs::write(&path, format!("<log>{log}</log>")).unwrap();
    let importer = OCEL::importer().skip_invalid(true);
    let (ocel, report) = importer.import(&path).unwrap();
    assert_eq!(
        warnings(&report),
        [
            (Issue::Syntax, 5),
            (Issue::ValueType, 1),
            (Issue::DuplicateEventValue, 1),
            (Issue::Time, 1),
        ],
        "each one once, although the file is read twice"
    );
    let ids: Vec<_> = ocel.events().map(|e| e.id()).collect();
    assert_eq!(ids, ["a_1", "a_2"]);
    let n = ocel.event("a_2").unwrap().value("n").unwrap();
    assert_eq!(n, Some(Value::Integer(4)));
    assert_eq!(ocel.event("a_1").unwrap().links().len(), 2);
}

const NOON: &str = "2024-01-09T12:00:00Z";
