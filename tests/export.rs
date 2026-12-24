//! Exporting to every format and importing back.

use std::fs;

use oceldb::io::export::export;
use oceldb::io::import::{Importer, Issue};
use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

const FORMATS: [&str; 3] = ["json", "xml", "sqlite"];

/// Text that JSON and XML must escape: quotes, markup, line breaks and
/// carriage returns, tabs, non-ASCII.
const NOTE: &str = "line\nbreak\r\n\t<b> & \\ \"x\" 'y' ✓";

/// A log with every data type and the edge cases of JSON and XML text.
fn sample() -> OCEL {
    OCEL::builder()
        .activity("unused activity")
        .otype("unused type")
        .event_field("pay", "amount", DataType::Float)
        .event_field("pay", "count", DataType::Integer)
        .event_field("pay", "ok", DataType::Boolean)
        .event_field("pay", "note", DataType::String)
        .event_field("pay", "due", DataType::Time)
        .event_field("pay", "never set", DataType::String)
        .object_field("order", "status", DataType::String)
        .object_field("order", "weight", DataType::Float)
        .object("o1", "order")
        .object("o2 \"quoted\"\t<✓>", "order")
        .object("i1", "item")
        .object_value(
            "o1",
            "status",
            EffectiveTime::Initial,
            Value::String("open"),
        )
        .object_value("o1", "status", t(20), Value::String("paid"))
        .object_value("o1", "status", t(20), Value::String("paid again"))
        .object_value("o1", "weight", t(-5), Value::Float(f64::NAN))
        .object_value("o1", "weight", t(30), Value::Float(0.1 + 0.2))
        .relation("o1", "i1", Some("contains"))
        .relation("o1", "i1", Some("contains"))
        .relation("o2 \"quoted\"\t<✓>", "o1", Some(""))
        .relation("i1", "o1", None)
        .event("e1", "pay", t(1_641_740_400_000_250))
        .event("e2", "pay", t(i64::MIN))
        .event("e3", "pay", t(i64::MAX))
        .event("e4", "ship", t(-1))
        .event_value("e1", "amount", Value::Float(f64::INFINITY))
        .event_value("e1", "count", Value::Integer(i64::MIN))
        .event_value("e1", "ok", Value::Boolean(false))
        .event_value("e1", "note", Value::String(NOTE))
        .event_value("e1", "due", Value::Time(t(7)))
        .event_value("e2", "amount", Value::Float(0.5))
        .event_value("e2", "count", Value::Integer(i64::MAX))
        .event_value("e2", "note", Value::String(""))
        .event_value("e3", "amount", Value::Float(1e300))
        .link("e1", "o1", Some("order"))
        .link("e1", "o1", Some("order"))
        .link("e1", "i1", None)
        .link("e4", "o2 \"quoted\"\t<✓>", Some(""))
        .build()
        .unwrap()
}

/// Exports `ocel` and returns the text.
fn text(ocel: &OCEL, dir: &std::path::Path, name: &str) -> String {
    let path = dir.join(name);
    export(ocel, &path).unwrap();
    fs::read_to_string(path).unwrap()
}

#[test]
fn export_and_import_are_inverse_in_every_format() {
    let dir = tempfile::tempdir().unwrap();
    let ocel = sample();
    // The JSON export lists every record in the log's own order, so equal
    // exports mean equal logs.
    let reference = text(&ocel, dir.path(), "reference.json");
    for format in FORMATS {
        let path = dir.path().join(format!("a.{format}"));
        ocel.export(&path).unwrap();
        let direct: OCEL = OCEL::read(&path).unwrap();
        assert_eq!(
            text(&direct, dir.path(), "direct.json"),
            reference,
            "{format}"
        );

        let (again, report) = OCEL::importer().import(&path).unwrap();
        // The sample repeats a link and a relation and gives o1 two
        // statuses at one time: kept, and reported.
        let found: Vec<_> = report
            .warnings()
            .iter()
            .map(|w| (w.issue, w.count))
            .collect();
        let expected = [
            (Issue::DuplicateRelationship, 2),
            (Issue::SameTimeConflict, 1),
        ];
        assert_eq!(found, expected, "{format}");
        assert_eq!(text(&again, dir.path(), "b.json"), reference, "{format}");
        let exported = fs::read(&path).unwrap();
        export(&again, &path).unwrap();
        assert_eq!(fs::read(&path).unwrap(), exported, "{format} is a fixpoint");
        check(&again);
    }
}

#[test]
fn every_format_gives_the_same_store() {
    let dir = tempfile::tempdir().unwrap();
    let ocel = sample();
    let mut stores = Vec::new();
    for format in FORMATS {
        let path = dir.path().join(format!("a.{format}"));
        export(&ocel, &path).unwrap();
        let store = dir.path().join(format!("store-{format}"));
        OCEL::importer().import_to(&path, &store).unwrap();
        stores.push(store);
    }
    let files = walk(&stores[0]);
    assert!(files.len() > 10);
    for store in &stores[1..] {
        assert_eq!(walk(store).len(), files.len());
        for file in &files {
            let other = store.join(file.strip_prefix(&stores[0]).unwrap());
            assert_eq!(
                fs::read(file).unwrap(),
                fs::read(&other).unwrap(),
                "{other:?}"
            );
        }
    }
}

fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = vec![];
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(walk(&path));
        } else {
            files.push(path);
        }
    }
    files.sort();
    files
}

/// Spot checks of what the comparison of exports covers.
fn check(ocel: &OCEL) {
    let e1 = ocel.event("e1").unwrap();
    assert_eq!(e1.time(), t(1_641_740_400_000_250));
    assert_eq!(e1.value("count").unwrap(), Some(Value::Integer(i64::MIN)));
    assert_eq!(
        e1.value("amount").unwrap(),
        Some(Value::Float(f64::INFINITY))
    );
    assert_eq!(e1.value("note").unwrap(), Some(Value::String(NOTE)));
    assert_eq!(ocel.event("e3").unwrap().time(), t(i64::MAX));
    let o1 = ocel.object("o1").unwrap();
    assert_eq!(
        o1.value_at("weight", t(30)).unwrap(),
        Some(Value::Float(0.1 + 0.2))
    );
    let weight = o1.value_at("weight", t(0)).unwrap();
    assert!(matches!(weight, Some(Value::Float(f)) if f.is_nan()));
    let qualifiers: Vec<_> = ocel
        .event("e4")
        .unwrap()
        .links()
        .map(|l| l.qualifier())
        .collect();
    assert_eq!(
        qualifiers,
        [Some("")],
        "an empty qualifier is not an absent one"
    );
}

#[test]
fn control_characters_survive_json_and_sqlite_but_not_xml() {
    let s = "nul \u{0} bell \u{7}";
    let ocel = OCEL::builder()
        .event_field("a", "s", DataType::String)
        .event("e1", "a", t(0))
        .event_value("e1", "s", Value::String(s))
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for format in ["json", "sqlite"] {
        let path = dir.path().join(format!("a.{format}"));
        export(&ocel, &path).unwrap();
        let (again, _) = OCEL::importer().import(&path).unwrap();
        let value = again.event("e1").unwrap().value("s").unwrap();
        assert_eq!(value, Some(Value::String(s)), "{format}");
    }
    let xml = dir.path().join("a.xml");
    let error = export(&ocel, &xml).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(!xml.exists());
}

#[test]
fn negative_zero_survives_json_and_xml_but_not_sqlite() {
    let ocel = OCEL::builder()
        .event_field("a", "x", DataType::Float)
        .event("e1", "a", t(0))
        .event_value("e1", "x", Value::Float(-0.0))
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for format in FORMATS {
        let path = dir.path().join(format!("a.{format}"));
        export(&ocel, &path).unwrap();
        let (again, _) = OCEL::importer().import(&path).unwrap();
        let x = again.event("e1").unwrap().value("x").unwrap();
        let Some(Value::Float(x)) = x else {
            panic!("{x:?}")
        };
        assert_eq!(x.is_sign_negative(), format != "sqlite", "{format}");
    }
}

#[test]
fn a_value_at_the_epoch_comes_back_initial() {
    let ocel = OCEL::builder()
        .object_field("order", "status", DataType::String)
        .object("o1", "order")
        .object_value("o1", "status", t(0), Value::String("open"))
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for format in FORMATS {
        let path = dir.path().join(format!("a.{format}"));
        export(&ocel, &path).unwrap();
        let history = |importer: Importer| {
            let (ocel, _) = importer.import(&path).unwrap();
            let o1 = ocel.object("o1").unwrap();
            o1.history("status")
                .unwrap()
                .map(|(at, _)| at)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            history(OCEL::importer()),
            [EffectiveTime::Initial],
            "{format}"
        );
        let kept = history(OCEL::importer().epoch_is_initial(false));
        assert_eq!(kept, [EffectiveTime::At(t(0))], "{format}");
    }
}

#[test]
fn unknown_formats_and_failed_writes_leave_no_file() {
    let ocel = sample();
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("log.csv");
    let error = ocel.export(&csv).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
    assert!(!csv.exists());
    assert!(export(&ocel, dir.path().join("missing/log.json")).is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

/// Others can read an export or a store as far as they can read any new file.
#[test]
#[cfg(unix)]
fn files_get_the_usual_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let mode = |path: &std::path::Path| fs::metadata(path).unwrap().permissions().mode();
    let (file, folder) = (dir.path().join("file"), dir.path().join("folder"));
    fs::write(&file, "").unwrap();
    fs::create_dir(&folder).unwrap();

    for format in FORMATS {
        let path = dir.path().join("log").with_extension(format);
        sample().export(&path).unwrap();
        assert_eq!(mode(&path), mode(&file), "{format}");
    }
    let store = dir.path().join("store");
    OCEL::builder().write(&store).unwrap();
    assert_eq!(mode(&store), mode(&folder));
    assert_eq!(mode(&store.join("manifest")), mode(&file));
}
