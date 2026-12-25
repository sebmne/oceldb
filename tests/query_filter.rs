//! Filters against a direct reading of three-valued logic: a condition is
//! true, false, or unknown because a value is missing.

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use oceldb::expr::{
    Condition, EventVar, LinkVar, ObjectVar, RelationVar, Scope, Steps, Tested, field,
};
use oceldb::query::Log;
use oceldb::{
    DataType, Direction, EffectiveTime, Event, Link, OCEL, Object, PlanError, Query, QueryError,
    Relation, Timestamp, Value,
};

fn at(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

/// Every link and relation is told apart by its endpoints.
fn log() -> OCEL {
    OCEL::builder()
        .event_field("pay", "note", DataType::String)
        .event_field("ship", "note", DataType::String)
        .event_field("pay", "amount", DataType::Float)
        .event_field("ship", "amount", DataType::Integer)
        .object_field("order", "status", DataType::String)
        .object_field("box", "status", DataType::String)
        .object_field("order", "limit", DataType::Time)
        .event("e1", "pay", at(2))
        .event("e2", "ship", at(1))
        .event("ship", "ship", at(3))
        .event("e4", "pack", at(-3))
        .object("i1", "item")
        .object("o1", "order")
        .object("order", "order")
        .object("box", "box")
        .event_value("e1", "note", Value::String("urgent"))
        .event_value("e2", "note", Value::String(""))
        .event_value("e1", "amount", Value::Float(1.5))
        .event_value("e2", "amount", Value::Integer(7))
        .object_value(
            "o1",
            "status",
            EffectiveTime::Initial,
            Value::String("open"),
        )
        .object_value("o1", "status", at(5), Value::String("paid"))
        .object_value("box", "status", at(5), Value::String("open"))
        .object_value("o1", "limit", at(0), Value::Time(at(9)))
        .link("e1", "o1", Some("order"))
        .link("e1", "i1", None)
        .link("e2", "o1", Some(""))
        .link("e2", "i1", Some("item"))
        .link("e4", "i1", Some("order"))
        .relation("o1", "i1", Some("has"))
        .relation("o1", "order", None)
        .relation("box", "i1", Some(""))
        .relation("box", "o1", Some("item"))
        .build()
        .unwrap()
}

type On<'a, S> = Steps<Log<'a>, S>;
/// A condition in the query and what it says about a record.
type Case<S, H> = (fn(&Steps<Tested, S>) -> Condition, fn(H) -> Option<bool>);

/// The first two columns, which identify every kind of record here.
fn keys(batch: &RecordBatch) -> Vec<String> {
    let cell = |c, row| batch.column(c).as_string::<i64>().value(row);
    let rows = 0..batch.num_rows();
    let mut keys: Vec<_> = rows
        .map(|r| format!("{} {}", cell(0, r), cell(1, r)))
        .collect();
    keys.sort();
    keys
}

fn and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn not(a: Option<bool>) -> Option<bool> {
    a.map(|a| !a)
}

fn or(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    not(and(not(a), not(b)))
}

fn text(value: Option<Value<'_>>) -> Option<&str> {
    match value? {
        Value::String(text) => Some(text),
        _ => None,
    }
}

/// Every status the object ever had, if its type has a status.
fn statuses(object: Object<'_>) -> Option<Vec<&str>> {
    let history = object.history("status").ok()?;
    Some(history.filter_map(|(_, value)| text(Some(value))).collect())
}

fn has_target(object: Object, qualifier: &str) -> bool {
    let mut relations = object.relations(Direction::Outgoing);
    relations.any(|r| r.qualifier() == Some(qualifier))
}

/// Checks each case, each pair of cases and their negations.
fn check<S: Clone, H: Copy>(
    all: &On<'_, S>,
    records: &[H],
    key: impl Fn(H) -> String,
    cases: &[Case<S, H>],
) {
    let same = |query: On<'_, S>, truth: &dyn Fn(H) -> Option<bool>, what: &str| {
        let kept = records.iter().filter(|&&r| truth(r) == Some(true));
        let mut expected: Vec<_> = kept.map(|&r| key(r)).collect();
        expected.sort();
        assert_eq!(keys(&query.collect().unwrap()), expected, "{what}");
    };
    for (i, (p, a)) in cases.iter().enumerate() {
        same(all.filter(p), a, &format!("{i}"));
        same(all.filter(|r| !p(r)), &|r| not(a(r)), &format!("not {i}"));
        for (j, (q, b)) in cases.iter().enumerate() {
            let what = |form: &str| format!("{form} of {i} and {j}");
            same(
                all.filter(|r| p(r).and(q(r))),
                &|r| and(a(r), b(r)),
                &what("and"),
            );
            same(
                all.filter(|r| p(r).or(q(r))),
                &|r| or(a(r), b(r)),
                &what("or"),
            );
            same(
                all.filter(|r| !p(r).and(q(r))),
                &|r| not(and(a(r), b(r))),
                &what("nand"),
            );
            same(
                all.filter(|r| !p(r).or(!q(r))),
                &|r| not(or(a(r), not(b(r)))),
                &what("nor"),
            );
            same(all.filter(p).filter(q), &|r| and(a(r), b(r)), &what("both"));
        }
    }
}

#[test]
fn conditions_on_events() {
    let ocel = log();
    let cases: &[Case<EventVar, Event>] = &[
        (|e| e.id().eq("e2"), |e| Some(e.id() == "e2")),
        (|e| e.id().eq("unknown"), |_| Some(false)),
        (
            |e| e.id().is_in(["e1", "e4", "e1", "unknown"]),
            |e| Some(["e1", "e4"].contains(&e.id())),
        ),
        (|e| e.id().is_in([""; 0]), |_| Some(false)),
        (
            |e| e.activity().eq("ship"),
            |e| Some(e.activity().name() == "ship"),
        ),
        (
            |e| e.activity().is_in(["pay", "pack"]),
            |e| Some(e.activity().name() != "ship"),
        ),
        (
            |e| e.activity().eq(e.id()),
            |e| Some(e.activity().name() == e.id()),
        ),
        (|e| e.time().eq(at(1)), |e| Some(e.time() == at(1))),
        (|e| e.time().lt(at(1)), |e| Some(e.time() < at(1))),
        (|e| e.time().le(at(1)), |e| Some(e.time() <= at(1))),
        (|e| e.time().gt(at(1)), |e| Some(e.time() > at(1))),
        (|e| e.time().ge(at(1)), |e| Some(e.time() >= at(1))),
        (
            |e| e.time().is_in([at(1), at(3)]),
            |e| Some(e.time() == at(1) || e.time() == at(3)),
        ),
        (|e| e.links().at_least(0), |_| Some(true)),
        (|e| e.links().at_most(0), |e| Some(e.links().len() == 0)),
        (
            |e| e.filter(|e| e.activity().eq("pay")).exists(),
            |e| Some(e.activity().name() == "pay"),
        ),
        (
            |e| e.objects_via("order").with_otype("item").exists(),
            |e| {
                let item = |l: Link| l.object().otype().name() == "item";
                Some(e.links().any(|l| l.qualifier() == Some("order") && item(l)))
            },
        ),
        (
            |e| e.links().filter(|l| !l.qualifier().eq("order")).exactly(0),
            |e| {
                let other = |l: Link| l.qualifier().is_some_and(|q| q != "order");
                Some(!e.links().any(other))
            },
        ),
        (
            |e| e.objects().with(|o| o.targets_via("has")).exists(),
            |e| Some(e.links().any(|l| has_target(l.object(), "has"))),
        ),
        (
            |e| e.objects().without(|o| o.targets_via("has")).exists(),
            |e| Some(e.links().any(|l| !has_target(l.object(), "has"))),
        ),
        (
            |e| e.value("note").eq("urgent"),
            |e| text(e.value("note").ok()?).map(|v| v == "urgent"),
        ),
        (
            |e| e.value("note").is_in(["", "other"]),
            |e| text(e.value("note").ok()?).map(str::is_empty),
        ),
        (
            |e| e.value::<String>("note").is_null(),
            |e| Some(e.value("note").ok()?.is_none()),
        ),
        (
            |e| e.value("note").eq(e.activity()),
            |e| text(e.value("note").ok()?).map(|v| v == e.activity().name()),
        ),
        (
            |e| e.value(field::float("amount")).gt(1.0),
            |e| match e.value("amount").ok()?? {
                Value::Float(v) => Some(v > 1.0),
                _ => None,
            },
        ),
        (
            |e| e.value(field::integer("amount")).le(7),
            |e| match e.value("amount").ok()?? {
                Value::Integer(v) => Some(v <= 7),
                _ => None,
            },
        ),
    ];
    let records: Vec<_> = ocel.events().collect();
    let key = |e: Event| format!("{} {}", e.id(), e.activity().name());
    check(&Query::new(&ocel).events(), &records, key, cases);
}

#[test]
fn conditions_on_objects() {
    let ocel = log();
    let cases: &[Case<ObjectVar, Object>] = &[
        (|o| o.id().eq("o1"), |o| Some(o.id() == "o1")),
        (
            |o| o.otype().eq("order"),
            |o| Some(o.otype().name() == "order"),
        ),
        (
            |o| o.otype().is_in(["box", "item"]),
            |o| Some(o.otype().name() != "order"),
        ),
        (
            |o| o.id().is_in([o.otype(), "i1".into()]),
            |o| Some(o.id() == o.otype().name() || o.id() == "i1"),
        ),
        (
            |o| o.targets_via("has").exists(),
            |o| Some(has_target(o, "has")),
        ),
        (
            |o| o.sources().exactly(0),
            |o| Some(o.relations(Direction::Incoming).len() == 0),
        ),
        (
            |o| o.events().objects().with_otype("order").exists(),
            |o| {
                let order = |l: Link| l.object().otype().name() == "order";
                Some(o.links().any(|l| l.event().links().any(order)))
            },
        ),
        (
            |o| o.value_at("status", at(4)).eq("open"),
            |o| text(o.value_at("status", at(4)).ok()?).map(|v| v == "open"),
        ),
        (
            |o| o.value_at("status", at(5)).eq("open"),
            |o| text(o.value_at("status", at(5)).ok()?).map(|v| v == "open"),
        ),
        (
            |o| o.value_at::<String>("status", at(4)).is_null(),
            |o| Some(o.value_at("status", at(4)).ok()?.is_none()),
        ),
        (
            |o| o.value_at("limit", at(0)).lt(at(10)),
            |o| match o.value_at("limit", at(0)).ok()?? {
                Value::Time(v) => Some(v < at(10)),
                _ => None,
            },
        ),
        (
            |o| o.values("status").any(|v| v.eq("open")),
            |o| Some(statuses(o)?.contains(&"open")),
        ),
        (
            |o| o.values("status").any(|v| v.is_in(["paid", "typo"])),
            |o| Some(statuses(o)?.contains(&"paid")),
        ),
        (
            |o| o.values("status").all(|v| v.eq("open")),
            |o| Some(statuses(o)?.iter().all(|&v| v == "open")),
        ),
        (
            |o| {
                o.values("status")
                    .all(|v| (!v.eq("open")).and(!v.eq("paid")))
            },
            |o| Some(statuses(o)?.is_empty()),
        ),
        // Both conditions are about the same value.
        (
            |o| o.values("status").any(|v| v.eq("open").and(v.eq("paid"))),
            |o| statuses(o).map(|_| false),
        ),
        (
            |o| o.values::<String>("status").any(|v| v.is_null()),
            |o| statuses(o).map(|_| false),
        ),
        (
            |o| o.values("limit").any(|v| v.gt(at(3)).and(v.lt(at(10)))),
            |o| Some(o.history("limit").ok()?.len() == 1),
        ),
        (
            |o| {
                o.targets()
                    .filter(|o| o.values("status").all(|v| v.eq("open")))
                    .exists()
            },
            |o| {
                let open = |o: Object| statuses(o).is_some_and(|s| s.iter().all(|&s| s == "open"));
                Some(o.relations(Direction::Outgoing).any(|r| open(r.target())))
            },
        ),
    ];
    let records: Vec<_> = ocel.objects().collect();
    let key = |o: Object| format!("{} {}", o.id(), o.otype().name());
    check(&Query::new(&ocel).objects(), &records, key, cases);
}

#[test]
fn a_missing_qualifier_makes_a_comparison_neither_true_nor_false() {
    let ocel = log();
    let links: &[Case<LinkVar, Link>] = &[
        (
            |l| l.qualifier().eq("order"),
            |l| l.qualifier().map(|q| q == "order"),
        ),
        (
            |l| l.qualifier().eq(""),
            |l| l.qualifier().map(str::is_empty),
        ),
        (
            |l| l.qualifier().eq("unknown"),
            |l| l.qualifier().map(|_| false),
        ),
        (
            |l| l.qualifier().is_in(["item", "unknown"]),
            |l| l.qualifier().map(|q| q == "item"),
        ),
        (|l| l.qualifier().is_in([""; 0]), |_| Some(false)),
        (
            |l| l.qualifier().eq(l.qualifier()),
            |l| l.qualifier().map(|_| true),
        ),
        (
            |l| l.qualifier().is_null(),
            |l| Some(l.qualifier().is_none()),
        ),
        (
            |l| l.qualifier().is_not_null(),
            |l| Some(l.qualifier().is_some()),
        ),
    ];
    let records: Vec<_> = ocel.events().flat_map(|e| e.links()).collect();
    let key = |l: Link| format!("{} {}", l.event().id(), l.object().id());
    check(&Query::new(&ocel).events().links(), &records, key, links);

    let relations: &[Case<RelationVar, Relation>] = &[
        (
            |r| r.qualifier().eq("has"),
            |r| r.qualifier().map(|q| q == "has"),
        ),
        (
            |r| r.qualifier().is_null(),
            |r| Some(r.qualifier().is_none()),
        ),
    ];
    let outgoing = Direction::Outgoing;
    let objects = ocel.objects();
    let records: Vec<_> = objects.flat_map(|o| o.relations(outgoing)).collect();
    let key = |r: Relation| format!("{} {}", r.source().id(), r.target().id());
    let all = Query::new(&ocel).objects().relations(outgoing);
    check(&all, &records, key, relations);
}

#[test]
fn a_link_or_relation_has_the_properties_of_the_records_at_its_ends() {
    let ocel = log();
    let links: &[Case<LinkVar, Link>] = &[
        (
            |l| l.event().id().eq("e1"),
            |l| Some(l.event().id() == "e1"),
        ),
        (
            |l| l.object().otype().is_in(["item", "box"]),
            |l| Some(["item", "box"].contains(&l.object().otype().name())),
        ),
        (
            |l| l.event().time().gt(at(1)),
            |l| Some(l.event().time() > at(1)),
        ),
        (
            |l| l.event().value("note").eq("urgent"),
            |l| {
                let note = l.event().value("note").ok()?;
                text(note).map(|note| note == "urgent")
            },
        ),
        // Both ends at once.
        (
            |l| l.object().value_at("status", l.event().time()).eq("open"),
            |l| {
                let status = l.object().value_at("status", l.event().time()).ok()?;
                text(status).map(|status| status == "open")
            },
        ),
        (
            |l| l.object().values("status").any(|s| s.eq("paid")),
            |l| statuses(l.object()).map(|s| s.contains(&"paid")),
        ),
        // A path can go on from there.
        (
            |l| l.object().links().at_least(3),
            |l| Some(l.object().links().len() >= 3),
        ),
        (
            |l| l.object().with_otype("item").events().exactly(3),
            |l| Some(l.object().otype().name() == "item" && l.object().trace().count() == 3),
        ),
    ];
    let records: Vec<_> = ocel.events().flat_map(|e| e.links()).collect();
    let key = |l: Link| format!("{} {}", l.event().id(), l.object().id());
    check(&Query::new(&ocel).events().links(), &records, key, links);

    let relations: &[Case<RelationVar, Relation>] = &[
        (
            |r| r.source().id().eq("box"),
            |r| Some(r.source().id() == "box"),
        ),
        (
            |r| r.target().otype().eq("item"),
            |r| Some(r.target().otype().name() == "item"),
        ),
        (
            |r| r.source().otype().eq(r.target().otype()),
            |r| Some(r.source().otype() == r.target().otype()),
        ),
        (
            |r| r.target().sources().at_least(2),
            |r| Some(r.target().relations(Direction::Incoming).len() >= 2),
        ),
    ];
    let outgoing = Direction::Outgoing;
    let objects = ocel.objects();
    let records: Vec<_> = objects.flat_map(|o| o.relations(outgoing)).collect();
    let key = |r: Relation| format!("{} {}", r.source().id(), r.target().id());
    let all = Query::new(&ocel).objects().relations(outgoing);
    check(&all, &records, key, relations);
}

#[test]
fn shortcuts_and_filters_between_steps() {
    let ocel = log();
    let query = Query::new(&ocel);
    let (events, objects) = (query.events(), query.objects());
    let ids = |batch: RecordBatch| keys(&batch);

    let paid = events.with_activity("pay").objects().with_otype("order");
    assert_eq!(ids(paid.collect().unwrap()), ["o1 order"]);
    let via = objects.with_id("i1").events_via("order");
    assert_eq!(ids(via.collect().unwrap()), ["e4 pack"]);
    let unnamed = events.links().without_qualifier();
    assert_eq!(ids(unnamed.collect().unwrap()), ["e1 i1"]);
    let contents = objects.with_otypes(["box"]).targets_via("item");
    assert_eq!(ids(contents.collect().unwrap()), ["o1 order"]);

    let found = |events: On<'_, EventVar>| ids(events.collect().unwrap());
    assert_eq!(found(events.during(at(1)..at(3))), ["e1 pay", "e2 ship"]);
    assert_eq!(found(events.during(at(2)..=at(3))), ["e1 pay", "ship ship"]);
    assert_eq!(found(events.during(at(3)..at(1))), [""; 0]);
    assert_eq!(found(events.during::<Timestamp>(..)).len(), 4);
    assert_eq!(found(events.before(at(1))), ["e4 pack"]);
    assert_eq!(found(events.after(at(2))), ["ship ship"]);
}

#[test]
fn times_cover_the_whole_range_and_ties() {
    let mut log = OCEL::builder();
    for (i, time) in [i64::MAX, 0, i64::MIN, 0, 1].into_iter().enumerate() {
        log = log.event(&i.to_string(), "a", at(time));
    }
    let ocel = log.build().unwrap();
    let events = Query::new(&ocel).events();
    for bound in [i64::MIN, -1, 0, 1, i64::MAX].map(at) {
        let check = |found: On<'_, EventVar>, test: fn(&Timestamp, &Timestamp) -> bool| {
            let expected = ocel.events().filter(|e| test(&e.time(), &bound)).count();
            assert_eq!(found.collect().unwrap().num_rows(), expected, "{bound:?}");
        };
        check(events.filter(|e| e.time().eq(bound)), Timestamp::eq);
        check(events.filter(|e| !e.time().eq(bound)), Timestamp::ne);
        check(events.before(bound), Timestamp::lt);
        check(events.during(..=bound), Timestamp::le);
        check(events.after(bound), Timestamp::gt);
        check(events.during(bound..), Timestamp::ge);
    }
}

#[test]
fn numbers_that_are_not_comparable_make_comparisons_false() {
    let mut log = OCEL::builder().event_field("pay", "amount", DataType::Float);
    for (id, amount) in [("zero", 0.0), ("minus", -0.0), ("nan", f64::NAN)] {
        log = log.event(id, "pay", at(0));
        log = log.event_value(id, "amount", Value::Float(amount));
    }
    let ocel = log.event("none", "pay", at(0)).build().unwrap();
    let found = |condition: fn(&Steps<Tested, EventVar>) -> Condition| {
        let events = Query::new(&ocel).events().filter(condition);
        keys(&events.collect().unwrap())
    };
    let zeros = ["minus pay", "zero pay"];
    assert_eq!(found(|e| e.value("amount").eq(0.0)), zeros);
    assert_eq!(found(|e| e.value("amount").le(0.0)), zeros);
    assert_eq!(found(|e| !e.value("amount").le(0.0)), ["nan pay"]);
    assert!(found(|e| e.value("amount").eq(f64::NAN)).is_empty());
    let itself = found(|e| e.value::<f64>("amount").eq(e.value("amount")));
    assert_eq!(itself, zeros);
}

#[test]
fn id_lists_of_any_length() {
    const OBJECTS: usize = 200;
    let mut log = OCEL::builder().event("e", "pack", at(0));
    for i in 0..OBJECTS {
        let id = i.to_string();
        log = log.object(&id, "item").link("e", &id, None);
    }
    let ocel = log.build().unwrap();
    let query = Query::new(&ocel);
    for step in [1, 2, 63, 64, 65, OBJECTS] {
        let list = || (0..OBJECTS).step_by(step).map(|i| i.to_string());
        let ids = || list().chain(["0".into(), "unknown".into()]);
        let number = list().count();
        let count = |objects: On<'_, ObjectVar>| objects.collect().unwrap().num_rows();
        assert_eq!(count(query.objects().with_ids(ids())), number);
        assert_eq!(count(query.events().objects().with_ids(ids())), number);
        let others = query.objects().filter(|o| !o.id().is_in(ids()));
        assert_eq!(count(others), OBJECTS - number);
        let packed = query
            .events()
            .filter(|e| e.objects().with_ids(ids()).exactly(number));
        assert_eq!(packed.collect().unwrap().num_rows(), 1);
    }
}

/// Long lists are searched in another way than short ones.
#[test]
fn value_lists_of_any_length() {
    let mut log = OCEL::builder()
        .event_field("pay", "integer", DataType::Integer)
        .event_field("pay", "float", DataType::Float)
        .event_field("pay", "boolean", DataType::Boolean)
        .event_field("pay", "string", DataType::String)
        .event_field("pay", "time", DataType::Time)
        .event("missing", "pay", at(0));
    for (id, integer, float, boolean, string, time) in [
        ("e1", i64::MIN, -0.0, true, "", at(-1)),
        ("e2", -1, 0.0, true, "ü", at(0)),
        ("other", 1, f64::NAN, false, "u", at(1)),
    ] {
        log = log
            .event(id, "pay", at(0))
            .event_value(id, "integer", Value::Integer(integer))
            .event_value(id, "float", Value::Float(float))
            .event_value(id, "boolean", Value::Boolean(boolean))
            .event_value(id, "string", Value::String(string))
            .event_value(id, "time", Value::Time(time));
    }
    let ocel = log.build().unwrap();
    let check = |is_listed: &dyn Fn(&Steps<Tested, EventVar>) -> Condition| {
        let events = Query::new(&ocel).events();
        let listed = events.filter(is_listed).collect().unwrap();
        assert_eq!(keys(&listed), ["e1 pay", "e2 pay"]);
        let others = events.filter(|e| !is_listed(e)).collect().unwrap();
        assert_eq!(keys(&others), ["other pay"]);
    };
    for times in [1, 100] {
        check(&|e| e.value("integer").is_in([i64::MIN, -1, 5].repeat(times)));
        check(&|e| e.value("float").is_in([0.0, f64::NAN].repeat(times)));
        check(&|e| e.value("float").is_in([-0.0, 5.0].repeat(times)));
        check(&|e| e.value("boolean").is_in([true].repeat(times)));
        check(&|e| e.value("string").is_in(["", "ü", "typo"].repeat(times)));
        check(&|e| e.value("time").is_in([at(-1), at(0)].repeat(times)));
    }
}

#[test]
fn unknown_declarations_are_errors_even_without_any_match() {
    let ocel = log();
    let query = Query::new(&ocel);
    let nothing = query.events().with_id("unknown");
    let error = |query: On<'_, EventVar>| query.collect().unwrap_err();

    assert!(matches!(
        error(nothing.with_activity("typo")),
        QueryError::Plan(PlanError::UnknownActivity(name)) if name == "typo"
    ));
    assert!(matches!(
        error(nothing.filter(|e| !e.activity().is_in(["pay", "typo"]))),
        QueryError::Plan(PlanError::UnknownActivity(name)) if name == "typo"
    ));
    assert!(matches!(
        error(nothing.with(|e| e.objects().with_otype("typo"))),
        QueryError::Plan(PlanError::UnknownOType(name)) if name == "typo"
    ));
    assert!(matches!(
        nothing.objects().with_otype("typo").collect(),
        Err(QueryError::Plan(PlanError::UnknownOType(name))) if name == "typo"
    ));
}

#[test]
fn attribute_names_must_lead_to_one_type() {
    let ocel = log();
    let nothing = Query::new(&ocel).events().with_id("unknown");
    let error = |condition: fn(&Steps<Tested, EventVar>) -> Condition| {
        nothing.filter(condition).collect().unwrap_err()
    };

    assert!(matches!(
        error(|e| e.value("typo").eq("")),
        QueryError::Plan(PlanError::UnknownField(name)) if name == "typo"
    ));
    // Attributes of objects are none of events.
    assert!(matches!(
        error(|e| e.value("status").eq("open")),
        QueryError::Plan(PlanError::UnknownField(name)) if name == "status"
    ));
    let objects = Query::new(&ocel).objects().with_id("unknown");
    let values = objects.filter(|o| o.values("note").any(|v| v.eq("")));
    assert!(matches!(
        values.collect(),
        Err(QueryError::Plan(PlanError::UnknownField(name))) if name == "note"
    ));
    assert!(matches!(
        error(|e| e.value("amount").eq(1.5)),
        QueryError::Plan(PlanError::AmbiguousField(name)) if name == "amount"
    ));
    assert!(matches!(
        error(|e| e.value("note").eq(true)),
        QueryError::Plan(PlanError::FieldTypeMismatch { name, expected: DataType::Boolean }) if name == "note"
    ));
    assert!(matches!(
        error(|e| e.value(field::time("amount")).is_null()),
        QueryError::Plan(PlanError::FieldTypeMismatch { name, expected: DataType::Time }) if name == "amount"
    ));
}

#[test]
fn a_filter_only_reads_its_own_record() {
    let ocel = log();
    let query = Query::new(&ocel);

    let mut escaped = None;
    let _ = query.events().filter(|e| {
        escaped = Some(e.id());
        e.id().eq("e1")
    });
    let other = query.objects().filter(|o| o.id().eq(escaped.unwrap()));
    assert!(matches!(
        other.collect(),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));

    let mut escaped = None;
    let _ = query.events().filter(|e| {
        escaped = Some(e.clone());
        e.links().exists()
    });
    let other = query
        .objects()
        .filter(|_| escaped.unwrap().links().exists());
    assert!(matches!(
        other.collect(),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));

    let mut escaped = None;
    let _ = query.objects().filter(|o| {
        o.values("status").any(|v| {
            escaped = Some(v.clone());
            v.eq("open")
        })
    });
    let other = query.objects().filter(|_| escaped.unwrap().eq("open"));
    assert!(matches!(
        other.collect(),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));
}

#[test]
fn a_long_chain_of_conditions_does_not_exhaust_the_stack() {
    let ocel = log();
    let events = Query::new(&ocel).events().filter(|e| {
        let missing = (0..16_384).map(|_| e.id().eq("missing"));
        missing.fold(e.id().eq("e1"), Condition::or)
    });
    assert_eq!(keys(&events.collect().unwrap()), ["e1 pay"]);
}

#[test]
fn deeply_nested_filters_are_an_error() {
    fn nested(objects: &Steps<Tested, ObjectVar>, depth: usize) -> Condition {
        match depth {
            0 => objects.links().at_least(0),
            _ => objects.filter(|o| nested(o, depth - 1)).exists(),
        }
    }
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    let depth = |depth: usize| objects.filter(|o| nested(o, depth - 1)).collect();
    assert_eq!(depth(64).unwrap().num_rows(), 4);
    assert!(matches!(
        depth(65),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));

    fn repeated(objects: &Steps<Tested, ObjectVar>, depth: usize) -> Steps<Scope, ObjectVar> {
        match depth {
            0 => objects.targets(),
            _ => objects.reachable(1, |o| repeated(o, depth - 1)),
        }
    }
    let depth = |depth: usize| objects.reachable(1, |o| repeated(o, depth - 1)).collect();
    assert_eq!(depth(64).unwrap().num_rows(), 3);
    assert!(matches!(
        depth(65),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));

    // Filters one after the other are not nested.
    let many = (0..100).fold(objects, |objects, _| {
        objects.filter(|o| o.links().at_least(0))
    });
    assert_eq!(many.collect().unwrap().num_rows(), 4);
}
