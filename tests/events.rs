//! Events and activities, from the builder through the store to the API.

use oceldb::{BuildError, OCEL, Timestamp};

fn t(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

fn sample() -> oceldb::OCELBuilder {
    OCEL::builder()
        .event("e3", "ship", t(30))
        .event("e1", "order", t(10))
        .event("e2", "pay", t(20))
        .event("e4", "ship", t(20))
        .activity("cancel")
}

#[test]
fn events_are_in_time_order_with_ties_in_input_order() {
    let ocel = sample().build().unwrap();
    let ids: Vec<_> = ocel.events().map(|e| e.id()).collect();
    assert_eq!(ids, ["e1", "e2", "e4", "e3"]);
    assert_eq!(ocel.events().len(), 4);
}

#[test]
fn an_event_reads_its_id_time_and_activity() {
    let ocel = sample().build().unwrap();
    let e = ocel.event("e4").unwrap();
    assert_eq!(e.id(), "e4");
    assert_eq!(e.time(), t(20));
    assert_eq!(e.activity().name(), "ship");
    assert!(ocel.event("e9").is_none());
}

#[test]
fn an_activity_lists_its_events_in_time_order() {
    let ocel = sample().build().unwrap();
    let ship: Vec<_> = ocel
        .activity("ship")
        .unwrap()
        .events()
        .map(|e| e.id())
        .collect();
    assert_eq!(ship, ["e4", "e3"]);
    assert_eq!(ocel.activity("cancel").unwrap().events().len(), 0);
    assert!(ocel.activity("refund").is_none());
}

#[test]
fn activities_are_in_order_of_first_mention() {
    let ocel = sample().build().unwrap();
    let names: Vec<_> = ocel.activities().map(|a| a.name()).collect();
    assert_eq!(names, ["ship", "order", "pay", "cancel"]);
}

#[test]
fn a_duplicate_event_id_is_rejected() {
    let result = OCEL::builder()
        .event("e1", "a", t(1))
        .event("e1", "b", t(2))
        .build();
    assert!(matches!(result, Err(BuildError::DuplicateId(id)) if id == "e1"));
}

#[test]
fn an_empty_log_builds() {
    let ocel = OCEL::builder().build().unwrap();
    assert_eq!(ocel.events().len(), 0);
    assert_eq!(ocel.activities().len(), 0);
    assert!(ocel.event("e1").is_none());
}

#[test]
fn a_written_log_reopens_with_the_same_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    let written = sample().write(&path).unwrap();
    let reopened = OCEL::open(&path).unwrap();
    let read = |ocel: &OCEL| -> Vec<(String, i64, String)> {
        ocel.events()
            .map(|e| {
                (
                    e.id().to_owned(),
                    e.time().as_unix_micros(),
                    e.activity().name().to_owned(),
                )
            })
            .collect()
    };
    assert_eq!(read(&written), read(&reopened));
    assert_eq!(reopened.event("e2").unwrap().activity().name(), "pay");
}

#[test]
fn opening_a_directory_that_is_not_a_store_fails() {
    let dir = tempfile::tempdir().unwrap();
    assert!(OCEL::open(dir.path()).is_err());
}

#[test]
fn many_events_survive_the_hash_index() {
    let mut b = OCEL::builder();
    for i in 0..10_000 {
        b = b.event(
            &format!("ev-{i}"),
            if i % 3 == 0 { "a" } else { "b" },
            t(10_000 - i),
        );
    }
    let ocel = b.build().unwrap();
    for i in (0..10_000).step_by(97) {
        assert_eq!(
            ocel.event(&format!("ev-{i}")).unwrap().time(),
            t(10_000 - i)
        );
    }
    assert_eq!(ocel.activity("a").unwrap().events().len(), 3334);
    let times: Vec<_> = ocel
        .activity("b")
        .unwrap()
        .events()
        .map(|e| e.time())
        .collect();
    assert!(times.is_sorted());
}

#[test]
fn an_event_is_in_its_activity_and_only_there() {
    // e ∈ a.events() ⇔ e.activity() = a, in both directions.
    let ocel = sample().build().unwrap();
    for a in ocel.activities() {
        for e in a.events() {
            assert_eq!(e.activity().name(), a.name());
        }
    }
    for e in ocel.events() {
        let a = e.activity();
        assert_eq!(a.events().filter(|x| x.id() == e.id()).count(), 1);
        let elsewhere = ocel.activities().filter(|b| b.name() != a.name());
        assert_eq!(
            elsewhere
                .flat_map(|b| b.events())
                .filter(|x| x.id() == e.id())
                .count(),
            0
        );
    }
}

#[test]
fn an_events_index_is_its_position_and_nth_finds_it() {
    let ocel = sample().object("o1", "order").build().unwrap();
    for (i, e) in ocel.events().enumerate() {
        assert_eq!(e.index(), i);
        assert_eq!(ocel.events().nth(i).map(|x| x.id()), Some(e.id()));
    }
    let mut events = ocel.events();
    assert_eq!(events.nth(1).map(|e| e.id()), Some("e2"));
    assert_eq!(events.len(), 2, "nth consumes what it skips");
    assert!(events.nth(2).is_none());
    assert_eq!(events.len(), 0);
    // The events of one activity keep their positions in the log.
    let ship = ocel.activity("ship").unwrap();
    let idx: Vec<_> = ship.events().map(|e| e.index()).collect();
    assert_eq!(idx, [2, 3]);
    let o1 = ocel.object("o1").unwrap();
    assert_eq!(ocel.objects().nth(o1.index()).map(|o| o.id()), Some("o1"));
}

#[test]
fn the_index_of_a_declaration_is_its_position() {
    let ocel = sample().object("o1", "order").object("i1", "item");
    let ocel = ocel.activity("unused").build().unwrap();
    let positions: Vec<_> = ocel.activities().map(|a| a.index()).collect();
    assert_eq!(positions, Vec::from_iter(0..ocel.activities().len()));
    let positions: Vec<_> = ocel.otypes().map(|t| t.index()).collect();
    assert_eq!(positions, [0, 1]);
    let item = ocel.object("i1").unwrap().otype();
    assert_eq!(ocel.otypes().nth(item.index()), Some(item));
}
