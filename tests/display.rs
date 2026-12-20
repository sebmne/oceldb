//! A log, its records and their types as tables.

use oceldb::{DataType, EffectiveTime, OCEL, Timestamp, Value};

fn t(minutes: i64) -> Timestamp {
    Timestamp::from_unix_micros(minutes * 60_000_000)
}

fn sample() -> OCEL {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Float)
        .event_field("pay", "note", DataType::String)
        .object_field("order", "status", DataType::String)
        .object_field("order", "items", DataType::Integer)
        .object("o1", "order")
        .object("ana", "person")
        .object_value(
            "o1",
            "status",
            EffectiveTime::Initial,
            Value::String("open"),
        )
        .object_value("o1", "status", t(2), Value::String("paid"))
        .object_value("o1", "items", EffectiveTime::Initial, Value::Integer(3))
        .event("e1", "pay", t(2))
        .event_value("e1", "amount", Value::Float(10.0))
        .event_value("e1", "note", Value::String("two\nlines"))
        .link("e1", "o1", Some("target"))
        .link("e1", "ana", None)
        .event("e0", "open", t(1))
        .build()
        .unwrap()
}

#[test]
fn events_show_their_objects_and_attributes() {
    let expected = "\
events: 2
┌────┬──────────┬──────────────────────┬────────────────────────────────────┬──────────────────────────────────────────────┐
│ id ┆ activity ┆ time                 ┆ objects                            ┆ attributes                                   │
╞════╪══════════╪══════════════════════╪════════════════════════════════════╪══════════════════════════════════════════════╡
│ e0 ┆ open     ┆ 1970-01-01T00:01:00Z ┆                                    ┆                                              │
│ e1 ┆ pay      ┆ 1970-01-01T00:02:00Z ┆ (o1, order): target, (ana, person) ┆ (amount, float): 10.0, (note, string): two\\… │
└────┴──────────┴──────────────────────┴────────────────────────────────────┴──────────────────────────────────────────────┘";
    let shown = format!("{:124}", sample().events());
    assert_eq!(shown, expected, "\n{shown}");
}

#[test]
fn objects_show_their_last_values() {
    let expected = "\
objects: 2
┌─────┬────────┬─────────────────────────────────────────────┐
│ id  ┆ type   ┆ attributes                                  │
╞═════╪════════╪═════════════════════════════════════════════╡
│ o1  ┆ order  ┆ (status, string): paid, (items, integer): 3 │
│ ana ┆ person ┆                                             │
└─────┴────────┴─────────────────────────────────────────────┘";
    let shown = sample().objects().to_string();
    assert_eq!(shown, expected, "\n{shown}");
}

#[test]
fn types_show_their_size_and_attributes() {
    let ocel = sample();
    let expected = "\
activities: 2
┌──────────┬────────┬─────────────────────────────────┐
│ activity ┆ events ┆ attributes                      │
╞══════════╪════════╪═════════════════════════════════╡
│ pay      ┆ 1      ┆ (amount, float), (note, string) │
│ open     ┆ 1      ┆                                 │
└──────────┴────────┴─────────────────────────────────┘";
    let shown = ocel.activities().to_string();
    assert_eq!(shown, expected, "\n{shown}");
    let expected = "\
object types: 2
┌────────┬─────────┬────────────────────────────────────┐
│ type   ┆ objects ┆ attributes                         │
╞════════╪═════════╪════════════════════════════════════╡
│ order  ┆ 1       ┆ (status, string), (items, integer) │
│ person ┆ 1       ┆                                    │
└────────┴─────────┴────────────────────────────────────┘";
    let shown = ocel.otypes().to_string();
    assert_eq!(shown, expected, "\n{shown}");
}

#[test]
fn a_log_shows_its_types() {
    let ocel = sample();
    let (activities, otypes) = (ocel.activities(), ocel.otypes());
    let expected = format!("OCEL: 2 events, 2 objects\n{activities}\n{otypes}");
    assert_eq!(ocel.to_string(), expected);
    let expected = format!("OCEL: 2 events, 2 objects\n{activities:40}\n{otypes:40}");
    assert_eq!(format!("{ocel:40}"), expected, "both tables get the width");
}

#[test]
fn many_types_are_cut_like_records() {
    let log = |n: usize| {
        let names: Vec<_> = (0..n).map(|i| format!("a{i}")).collect();
        let builder = names.iter().fold(OCEL::builder(), |b, n| b.activity(n));
        builder.build().unwrap()
    };
    // Four lines of head and one below the rows.
    assert_eq!(log(50).activities().to_string().lines().count(), 55);
    let cut = log(51).activities().to_string();
    assert_eq!(cut.lines().count(), 56);
    assert!(cut.contains("│ a24") && !cut.contains("│ a25 ") && cut.contains("│ a26"));
}

#[test]
fn a_long_table_shows_both_ends() {
    let shown_ids = |n: usize| {
        let ids: Vec<_> = (0..n).map(|i| format!("e{i}")).collect();
        let builder = ids.iter().zip(0..);
        let ocel = builder
            .fold(OCEL::builder(), |b, (id, i)| b.event(id, "a", t(i)))
            .build()
            .unwrap();
        let shown = ocel.events().to_string();
        let rows = shown.lines().skip(4).filter_map(|l| l.split(' ').nth(1));
        rows.map(str::to_owned).collect::<Vec<_>>()
    };
    assert_eq!(shown_ids(0), [""; 0]);
    assert_eq!(shown_ids(10).len(), 10);
    let ends = [
        "e0", "e1", "e2", "e3", "e4", "…", "e6", "e7", "e8", "e9", "e10",
    ];
    assert_eq!(shown_ids(11), ends);
}

#[test]
fn printing_fits_any_width_and_consumes_nothing() {
    let ocel = sample();
    let mut events = ocel.events();
    for width in [0, 1, 16, 21, 40, 80, 100] {
        let shown = format!("{events:width$}");
        let widest = shown.lines().skip(1).map(|l| l.chars().count()).max();
        // Below 21 each of the five columns keeps one character.
        assert!(widest <= Some(width.max(21)), "{width}\n{shown}");
    }
    assert_eq!(events.len(), 2);
    events.next();
    assert!(events.to_string().starts_with("events: 1\n"));
}
