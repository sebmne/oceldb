//! Debug builds refuse a damaged store at open, with an error and not a
//! panic or wrong values later; release builds only check sizes and texts.
//! Each case changes one file of a copy.

// The byte helpers serve the debug-only cases.
#![cfg_attr(not(debug_assertions), allow(dead_code))]

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use oceldb::{BuildError, DataType, EffectiveTime, OCEL, OCELBuilder, Timestamp, Value};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

/// Every set non-empty, values of each kind, unsorted input.
fn sample() -> OCELBuilder {
    OCEL::builder()
        .event_field("pay", "note", DataType::String)
        .event_field("ship", "kg", DataType::Integer)
        .object_field("order", "status", DataType::String)
        .object_field("item", "price", DataType::Float)
        .object("i1", "item")
        .object("o1", "order")
        .object("i2", "item")
        .event("e2", "ship", t(20))
        .event("e1", "pay", t(10))
        .event("e3", "pay", t(30))
        .link("e2", "o1", Some("order"))
        .link("e2", "i1", None)
        .link("e1", "o1", Some("order"))
        .link("e3", "i2", Some("item"))
        .relation("o1", "i1", Some("contains"))
        .relation("o1", "i2", Some("contains"))
        .relation("i2", "o1", None)
        .event_value("e1", "note", Value::String("first"))
        .event_value("e3", "note", Value::String("third"))
        .event_value("e2", "kg", Value::Integer(4))
        .object_value(
            "o1",
            "status",
            EffectiveTime::Initial,
            Value::String("open"),
        )
        .object_value("o1", "status", t(30), Value::String("paid"))
        .object_value("o1", "status", t(10), Value::String("held"))
        .object_value("i2", "price", t(5), Value::Float(2.5))
}

/// A written store, in its own directory that outlives the test's checks.
fn store() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    drop(sample().write(&path).unwrap());
    (dir, path)
}

fn u32s(path: &Path) -> Vec<u32> {
    to_u32s(fs::read(path).unwrap())
}

fn to_u32s(bytes: Vec<u8>) -> Vec<u32> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| u32::from_le_bytes(*c))
        .collect()
}

fn put_u32s(path: &Path, values: &[u32]) {
    let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    fs::write(path, bytes).unwrap();
}

fn put_i64s(path: &Path, values: &[i64]) {
    let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    fs::write(path, bytes).unwrap();
}

fn i64s(path: &Path) -> Vec<i64> {
    fs::read(path)
        .unwrap()
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| i64::from_le_bytes(*c))
        .collect()
}

/// Applies `damage` to a fresh store and expects `open` to refuse it.
fn refused(what: &str, damage: impl FnOnce(&Path)) -> std::io::Error {
    let (_dir, path) = store();
    damage(&path);
    match OCEL::open(&path) {
        Ok(_) => panic!("{what}: a damaged store was opened"),
        Err(e) => e,
    }
}

fn invalid(what: &str, damage: impl FnOnce(&Path)) {
    let e = refused(what, damage);
    assert_eq!(e.kind(), ErrorKind::InvalidData, "{what}: {e}");
}

#[test]
fn the_sample_opens_and_reads() {
    let (_dir, path) = store();
    let ocel = OCEL::open(&path).unwrap();
    let o1 = ocel.object("o1").unwrap();
    assert_eq!(
        o1.value_at("status", t(20)).unwrap(),
        Some(Value::String("held"))
    );
    assert_eq!(
        ocel.event("e3").unwrap().value("note").unwrap(),
        Some(Value::String("third"))
    );
}

#[test]
fn a_missing_file_is_an_error() {
    let e = refused("missing", |p| {
        fs::remove_file(p.join("events/id.bytes")).unwrap()
    });
    assert_eq!(e.kind(), ErrorKind::NotFound);
    // Without it, the fibres would be read as if the links were sorted.
    let e = refused("missing members", |p| {
        fs::remove_file(p.join("links/object.members")).unwrap()
    });
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[test]
fn sizes_are_checked_in_every_build() {
    invalid("truncated column", |p| {
        let f = p.join("events/time");
        let b = fs::read(&f).unwrap();
        fs::write(f, &b[..b.len() - 8]).unwrap();
    });
    invalid("text shorter than its offsets", |p| {
        let f = p.join("objects/id.bytes");
        let b = fs::read(&f).unwrap();
        fs::write(f, &b[..b.len() - 1]).unwrap();
    });
}

/// Every build checks this, because reading an invalid text would be undefined
/// behavior.
#[test]
fn texts_must_be_utf8_with_valid_offsets() {
    let files = ["activities/name", "event_values/string", "objects/id"];
    for file in files
        .iter()
        .flat_map(|f| [format!("{f}.bytes"), format!("{f}.offsets")])
    {
        let (_dir, path) = store();
        let len = fs::read(path.join(&file)).unwrap().len();
        for i in 0..len {
            invalid(&format!("byte {i} of {file}"), |p| {
                let mut bytes = fs::read(p.join(&file)).unwrap();
                // Not part of any UTF-8 text, and too large for every offset.
                bytes[i] = 0xff;
                fs::write(p.join(&file), bytes).unwrap();
            });
        }
    }
    invalid("an offset within a character", |p| {
        let mut text = fs::read(p.join("objects/id.bytes")).unwrap();
        // The first two IDs have two bytes each. Now one character is in both.
        text[1..3].copy_from_slice("ü".as_bytes());
        fs::write(p.join("objects/id.bytes"), text).unwrap();
    });
}

#[test]
#[cfg(debug_assertions)]
fn positions_must_point_into_their_sets() {
    invalid("link object", |p| {
        let f = p.join("links/object");
        let mut v = u32s(&f);
        v[0] = 99;
        put_u32s(&f, &v);
    });
    invalid("link qualifier", |p| {
        let f = p.join("links/qualifier");
        let mut v = u32s(&f);
        v[0] = 7;
        put_u32s(&f, &v);
    });
    invalid("relation target", |p| {
        let f = p.join("relations/target");
        let mut v = u32s(&f);
        v[1] = 3;
        put_u32s(&f, &v);
    });
    invalid("activity", |p| {
        let f = p.join("events/activity");
        let mut v = u32s(&f);
        v[0] = 5;
        put_u32s(&f, &v);
    });
}

#[test]
#[cfg(debug_assertions)]
fn derived_files_must_agree_with_their_source() {
    invalid("fibre offsets", |p| {
        let f = p.join("events/activity.offsets");
        let mut v = u32s(&f);
        v[1] += 1;
        put_u32s(&f, &v);
    });
    invalid("rank", |p| {
        let f = p.join("events/rank");
        let mut v = u32s(&f);
        v.swap(0, 2);
        v[0] = 1;
        put_u32s(&f, &v);
    });
    invalid("copy of the events of links", |p| {
        let f = p.join("links/object.event");
        let mut v = u32s(&f);
        v[0] = (v[0] + 1) % 3;
        put_u32s(&f, &v);
    });
    invalid("object of an assignment", |p| {
        let f = p.join("object_values/object");
        let mut v = u32s(&f);
        v[0] = (v[0] + 1) % 3;
        put_u32s(&f, &v);
    });
    invalid("id index", |p| {
        let f = p.join("events/id.index");
        let mut v = u32s(&f);
        let i = v.iter().position(|&x| x != u32::MAX).unwrap();
        let j = v.iter().rposition(|&x| x != u32::MAX).unwrap();
        v.swap(i, j);
        put_u32s(&f, &v);
    });
    invalid("index without a free slot", |p| {
        let f = p.join("qualifiers/name.index");
        let v = u32s(&f);
        put_u32s(&f, &v[..1]);
    });
}

#[test]
#[cfg(debug_assertions)]
fn time_order_is_checked() {
    invalid("events", |p| {
        let f = p.join("events/time");
        let mut v = i64s(&f);
        v.swap(0, 2);
        put_i64s(&f, &v);
    });
    invalid("history", |p| {
        let f = p.join("object_values/at");
        let mut v = i64s(&f);
        let n = v.len();
        // o1's status: initial, held at 10, paid at 30. Swap the dated two.
        let k = v.iter().position(|&x| x == 10).unwrap();
        v.swap(k, k + 1);
        assert!(k + 1 < n);
        put_i64s(&f, &v);
    });
}

#[test]
#[cfg(debug_assertions)]
fn value_blocks_must_lie_in_their_columns() {
    invalid("event field start", |p| {
        let f = p.join("event_fields/start");
        let mut v = u32s(&f);
        v[0] = 1000;
        put_u32s(&f, &v);
    });
    invalid("object field shift", |p| {
        let f = p.join("object_fields/shift");
        let mut v = u32s(&f);
        v[0] = v[0].wrapping_add(1000);
        put_u32s(&f, &v);
    });
    invalid("history bounds", |p| {
        let f = p.join("object_values/starts");
        let mut v = u32s(&f);
        let n = v.len();
        v[n - 1] += 1;
        put_u32s(&f, &v);
    });
}

#[test]
fn a_failed_write_leaves_nothing_and_can_be_retried() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    let r = sample().link("e1", "ghost", None).write(&path);
    assert!(matches!(r, Err(BuildError::UnknownId(_))));
    assert!(!path.exists(), "no store left behind");
    assert_eq!(
        fs::read_dir(dir.path()).unwrap().count(),
        0,
        "no temporary left behind"
    );
    sample().write(&path).unwrap();
    assert!(OCEL::open(&path).is_ok());
}

#[test]
fn writing_over_something_is_refused_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    fs::create_dir(&path).unwrap();
    fs::write(path.join("mine.txt"), "keep me").unwrap();
    let r = sample().write(&path);
    assert!(matches!(r, Err(BuildError::Io(e)) if e.kind() == ErrorKind::AlreadyExists));
    assert_eq!(
        fs::read_to_string(path.join("mine.txt")).unwrap(),
        "keep me"
    );
}
