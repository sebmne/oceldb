//! Conditions that read the records of the filters around them, against
//! nested loops over the handles of the public API.

use std::collections::HashSet;

use arrow_array::cast::AsArray;
use oceldb::expr::field::integer;
use oceldb::expr::{Condition, EventVar, ObjectVar, Steps, Tested, binding};
use oceldb::query::Log;
use oceldb::{
    DataType, Direction, EffectiveTime, Event, OCEL, Object, PlanError, Query, QueryError,
    Timestamp, Value,
};

fn at(time: u64) -> Timestamp {
    Timestamp::from_unix_micros(time as i64)
}

/// A log without any regularity. Its nested filters test more records than
/// are followed at once. Notes and limits are partly missing, and only
/// orders and shipments have a price.
fn log() -> OCEL {
    let mut state = 1u64;
    let mut random = move |below: u64| {
        // The generator of Lehmer, which is random enough here.
        state = state * 48271 % 2147483647;
        state % below
    };
    let mut log = OCEL::builder()
        .event_field("pay", "note", DataType::String)
        .event_field("ship", "note", DataType::String)
        .event_field("pay", "limit", DataType::Integer)
        .object_field("order", "price", DataType::Integer)
        .object_field("shipment", "price", DataType::Integer)
        .object_field("order", "state", DataType::String);
    for i in 0..200 {
        let id = format!("e{i}");
        let activity = ["pay", "ship", "pack"][random(3) as usize];
        log = log.event(&id, activity, at(random(100)));
        if activity != "pack" && random(3) > 0 {
            let note = ["a", "b", "o1"][random(3) as usize];
            log = log.event_value(&id, "note", Value::String(note));
        }
        if activity == "pay" && random(3) > 0 {
            log = log.event_value(&id, "limit", Value::Integer(random(20) as i64));
        }
    }
    for i in 0..40 {
        let id = format!("o{i}");
        let otype = ["order", "shipment", "item"][random(3) as usize];
        log = log.object(&id, otype);
        if otype != "item" {
            if random(2) == 0 {
                let price = Value::Integer(random(20) as i64);
                log = log.object_value(&id, "price", EffectiveTime::Initial, price);
            }
            for i in 0..random(3) {
                let price = Value::Integer(random(20) as i64);
                log = log.object_value(&id, "price", at(20 * i + random(20)), price);
            }
        }
        if otype == "order" && random(3) > 0 {
            let state = ["a", "b"][random(2) as usize];
            log = log.object_value(&id, "state", at(random(100)), Value::String(state));
        }
    }
    let qualifiers = [None, Some("a"), Some("b")];
    for _ in 0..500 {
        let (event, object) = (random(200), random(40));
        let qualifier = qualifiers[random(3) as usize];
        log = log.link(&format!("e{event}"), &format!("o{object}"), qualifier);
    }
    for _ in 0..80 {
        let (source, target) = (random(40), random(40));
        let qualifier = qualifiers[random(3) as usize];
        log = log.relation(&format!("o{source}"), &format!("o{target}"), qualifier);
    }
    log.build().unwrap()
}

/// A condition and what it says about a handle. `None` is neither true nor
/// false.
type Case<S, H> = (
    fn(&Steps<Tested, S>) -> Condition,
    for<'a> fn(H, &'a ()) -> Option<bool>,
);

fn found<S>(query: &Steps<Log<'_>, S>) -> HashSet<String> {
    let batch = query.collect().unwrap();
    let ids = batch.column(0).as_string::<i64>();
    ids.iter().map(|id| id.unwrap().to_owned()).collect()
}

fn check<S, H: Copy>(
    all: &Steps<Log<'_>, S>,
    handles: &[H],
    id: impl Fn(H) -> String,
    cases: &[Case<S, H>],
) {
    for (i, (condition, expected)) in cases.iter().enumerate() {
        let having = |answer| -> HashSet<String> {
            let handles = handles
                .iter()
                .filter(|&&h| expected(h, &()) == Some(answer));
            handles.map(|&h| id(h)).collect()
        };
        let (yes, no) = (having(true), having(false));
        assert!(!yes.is_empty(), "case {i} tests something");
        assert_eq!(found(&all.filter(condition)), yes, "case {i}");
        assert_eq!(
            found(&all.filter(|x| !condition(x))),
            no,
            "case {i} negated"
        );
    }
}

fn and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn or(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    and(a.map(|a| !a), b.map(|b| !b)).map(|both| !both)
}

fn sure(condition: Option<bool>) -> bool {
    condition == Some(true)
}

fn objects(event: Event<'_>) -> impl Iterator<Item = Object<'_>> {
    event.links().map(|l| l.object())
}

fn events(object: Object<'_>) -> impl Iterator<Item = Event<'_>> {
    object.links().map(|l| l.event())
}

fn targets(object: Object<'_>) -> impl Iterator<Item = Object<'_>> {
    object.relations(Direction::Outgoing).map(|r| r.target())
}

fn to_other_types(object: Object<'_>) -> impl Iterator<Item = Object<'_>> {
    targets(object).filter(move |t| t.otype() != object.otype())
}

/// An attribute, or `None` if it is missing or not declared.
fn text<'a>(event: Event<'a>, field: &str) -> Option<&'a str> {
    match event.value(field).ok()?? {
        Value::String(text) => Some(text),
        _ => unreachable!(),
    }
}

fn limit(event: Event<'_>) -> Option<i64> {
    match event.value("limit").ok()?? {
        Value::Integer(limit) => Some(limit),
        _ => unreachable!(),
    }
}

fn price(object: Object<'_>, time: Timestamp) -> Option<i64> {
    match object.value_at("price", time).ok()?? {
        Value::Integer(price) => Some(price),
        _ => unreachable!(),
    }
}

fn prices(object: Object<'_>) -> Option<Vec<i64>> {
    let integer = |(_, value)| match value {
        Value::Integer(price) => price,
        _ => unreachable!(),
    };
    Some(object.history("price").ok()?.map(integer).collect())
}

/// Whether any answer is true, or whether all are false.
fn any(answers: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    answers.fold(Some(false), or)
}

#[test]
fn events_with_nested_conditions() {
    let ocel = log();
    let handles: Vec<_> = ocel.events().collect();
    let cases: &[Case<EventVar, Event>] = &[
        // An object that is shipped later.
        (
            |e| {
                e.objects()
                    .events()
                    .filter(|later| later.activity().eq("ship").and(later.time().gt(e.time())))
                    .exists()
            },
            |e, _| {
                let later = |f: Event| f.activity().name() == "ship" && f.time() > e.time();
                Some(objects(e).flat_map(events).any(later))
            },
        ),
        // Counts the distinct other events of the same activity.
        (
            |e| {
                e.objects()
                    .events()
                    .filter(|f| (!f.id().eq(e.id())).and(e.activity().eq(f.activity())))
                    .at_least(3)
            },
            |e, _| {
                let others = objects(e).flat_map(events);
                let others = others.filter(|&f| f != e && f.activity() == e.activity());
                Some(others.collect::<HashSet<_>>().len() >= 3)
            },
        ),
        (
            |e| {
                e.links()
                    .filter(|l| l.qualifier().eq(e.value("note")))
                    .exactly(1)
            },
            |e, _| {
                let same = |q: Option<&str>| q.is_some() && q == text(e, "note");
                Some(e.links().filter(|l| same(l.qualifier())).count() == 1)
            },
        ),
        // Missing values on both sides, combined.
        (
            |e| {
                e.objects()
                    .filter(|o| {
                        let price = o.value_at(integer("price"), e.time());
                        price
                            .le(e.value(integer("limit")))
                            .or(!o.id().eq(e.value("note")))
                    })
                    .at_most(1)
            },
            |e, _| {
                let passes = |o: &Object| {
                    let cheap = price(*o, e.time()).zip(limit(e)).map(|(p, l)| p <= l);
                    sure(or(cheap, text(e, "note").map(|note| note != o.id())))
                };
                Some(objects(e).filter(passes).collect::<HashSet<_>>().len() <= 1)
            },
        ),
        (
            |e| {
                !e.objects()
                    .filter(|o| !o.value_at(integer("price"), e.time()).is_null())
                    .exists()
            },
            |e, _| {
                let null = |o: Object| Some(o.value_at("price", e.time()).ok()?.is_none());
                Some(!objects(e).any(|o| null(o) == Some(false)))
            },
        ),
        // A part that only depends on the inner record can be missing, too.
        (
            |e| {
                e.objects()
                    .events()
                    .filter(|f| !(f.value("note").eq("a").and(f.time().gt(e.time()))))
                    .at_least(9)
            },
            |e, _| {
                let both = |f: Event| {
                    let noted = text(f, "note").map(|note| note == "a");
                    and(noted, Some(f.time() > e.time()))
                };
                let others = objects(e)
                    .flat_map(events)
                    .filter(|&f| both(f) == Some(false));
                Some(others.collect::<HashSet<_>>().len() >= 9)
            },
        ),
        // The outer record alone, by name and by a path of its own.
        (
            |e| {
                e.objects()
                    .filter(|_| {
                        e.activity()
                            .is_in(["pay", "pack"])
                            .and(e.links().at_least(3))
                    })
                    .exists()
            },
            |e, _| {
                let named = ["pay", "pack"].contains(&e.activity().name());
                Some(named && e.links().len() >= 3)
            },
        ),
        // Two filters further out, and a path that starts there.
        (
            |e| {
                e.objects()
                    .filter(|o| {
                        o.targets()
                            .filter(|t| {
                                let shared = t.events().filter(|f| f.id().eq(e.id()));
                                shared.exists().and(!t.id().eq(o.id()))
                            })
                            .exists()
                    })
                    .exists()
            },
            |e, _| {
                let shared = |o: Object| targets(o).any(|t| t != o && events(t).any(|f| f == e));
                Some(objects(e).any(shared))
            },
        ),
        (
            |e| {
                e.objects()
                    .filter(|o| {
                        let later = e.objects().events().filter(|f| f.time().gt(e.time()));
                        later
                            .at_least(2)
                            .and(o.links().filter(|_| later.exists()).at_least(5))
                    })
                    .exists()
            },
            |e, _| {
                let later = objects(e).flat_map(events).filter(|f| f.time() > e.time());
                let later: HashSet<_> = later.collect();
                Some(later.len() >= 2 && objects(e).any(|o| o.links().len() >= 5))
            },
        ),
        // The values of an attribute against the outer record.
        (
            |e| {
                let limit = || e.value(integer("limit"));
                let within = e
                    .objects()
                    .filter(|o| o.values(integer("price")).any(|v| v.gt(limit())));
                within.exists()
            },
            |e, _| {
                let above = |o: Object| any(prices(o)?.iter().map(|&p| Some(p > limit(e)?)));
                Some(objects(e).any(|o| sure(above(o))))
            },
        ),
        (
            |e| {
                e.objects()
                    .filter(|o| {
                        o.values(integer("price"))
                            .all(|v| v.le(e.value(integer("limit"))))
                    })
                    .exists()
            },
            |e, _| {
                let below = |o: Object| {
                    any(prices(o)?.iter().map(|&p| Some(p > limit(e)?))).map(|any| !any)
                };
                Some(objects(e).any(|o| sure(below(o))))
            },
        ),
        // A repeated step inside another filter that reads the outer record.
        (
            |e| {
                e.objects()
                    .filter(|o| {
                        o.reachable(2, |x| {
                            x.targets().filter(|t| t.events().after(e.time()).exists())
                        })
                        .exists()
                    })
                    .exists()
            },
            |e, _| {
                // The first repetition decides whether anything is reached.
                let later = |t: Object| events(t).any(|f| f.time() > e.time());
                Some(objects(e).any(|o| targets(o).any(later)))
            },
        ),
        // Repeated steps that compare with the outer record.
        (
            |e| {
                e.objects()
                    .reachable(3, |o| {
                        let targets = o.targets();
                        targets.filter(|t| t.events().filter(|f| f.time().gt(e.time())).exists())
                    })
                    .at_least(3)
            },
            |e, _| {
                let later = |t: &Object| events(*t).any(|f| f.time() > e.time());
                let mut reached: HashSet<Object> = HashSet::new();
                let mut ends: HashSet<Object> = objects(e).collect();
                for _ in 0..3 {
                    ends = ends.into_iter().flat_map(targets).filter(later).collect();
                    reached.extend(&ends);
                }
                Some(reached.len() >= 3)
            },
        ),
    ];
    let all = Query::new(&ocel).events();
    check(&all, &handles, |e| e.id().to_owned(), cases);
}

#[test]
fn objects_with_nested_conditions() {
    let ocel = log();
    let handles: Vec<_> = ocel.objects().collect();
    let cases: &[Case<ObjectVar, Object>] = &[
        // The state of the outer object at the time of each event.
        (
            |o| {
                o.events()
                    .filter(|e| {
                        o.value_at(integer("price"), e.time())
                            .gt(e.value(integer("limit")))
                    })
                    .exists()
            },
            |o, _| {
                let above = |e: Event| Some(price(o, e.time())? > limit(e)?);
                Some(events(o).any(|e| sure(above(e))))
            },
        ),
        // A value that is tested on the outer object itself.
        (
            |o| {
                o.targets()
                    .filter(|t| {
                        o.values(integer("price")).any(|v| {
                            let same = t.values(integer("price")).any(|w| w.eq(v.clone()));
                            same.and(v.gt(5))
                        })
                    })
                    .exists()
            },
            |o, _| {
                let shares = |t: Object| {
                    let theirs = prices(t);
                    any(prices(o)?.into_iter().map(|p| {
                        let same = theirs.as_ref().map(|theirs| theirs.contains(&p));
                        and(same, Some(p > 5))
                    }))
                };
                Some(targets(o).any(|t| sure(shares(t))))
            },
        ),
        // Each value of an object against its events.
        (
            |o| {
                o.values(integer("price")).any(|v| {
                    o.events()
                        .filter(|e| e.value(integer("limit")).eq(v.clone()))
                        .exists()
                })
            },
            |o, _| {
                let limits: HashSet<_> = events(o).filter_map(limit).collect();
                Some(prices(o)?.iter().any(|p| limits.contains(p)))
            },
        ),
        // Each repetition only goes to objects of another type.
        (
            |o| {
                o.reachable(4, |x| x.targets().filter(|t| !t.otype().eq(x.otype())))
                    .at_least(4)
            },
            |o, _| {
                let mut reached: HashSet<Object> = HashSet::new();
                let mut ends = HashSet::from([o]);
                for _ in 0..4 {
                    ends = ends.into_iter().flat_map(to_other_types).collect();
                    reached.extend(&ends);
                }
                Some(reached.len() >= 4)
            },
        ),
        // Relations in both directions between the same two objects.
        (
            |o| {
                o.relations(Direction::Outgoing)
                    .filter(|r| {
                        let back = o.relations(Direction::Incoming);
                        back.filter(|b| b.qualifier().eq(r.qualifier())).exists()
                    })
                    .at_least(2)
            },
            |o, _| {
                let back: HashSet<_> = o.relations(Direction::Incoming).collect();
                let same = |q: Option<&str>| back.iter().any(|b| q.is_some() && b.qualifier() == q);
                let relations = o.relations(Direction::Outgoing);
                Some(relations.filter(|r| same(r.qualifier())).count() >= 2)
            },
        ),
    ];
    let all = Query::new(&ocel).objects();
    check(&all, &handles, |o| o.id().to_owned(), cases);
}

/// `reachable` on the main path has no filter around it, but each repetition
/// can still compare with its start.
#[test]
fn a_repeated_step_compares_with_its_start() {
    let ocel = log();
    let start = Query::new(&ocel).objects().with_ids(["o1", "o2"]);
    let other = start.reachable(3, |x| x.targets().filter(|t| !t.otype().eq(x.otype())));

    let mut expected = HashSet::new();
    let mut ends: HashSet<Object> = ["o1", "o2"].map(|id| ocel.object(id).unwrap()).into();
    for _ in 0..3 {
        ends = ends.into_iter().flat_map(to_other_types).collect();
        expected.extend(ends.iter().map(|o| o.id().to_owned()));
    }
    assert!(!expected.is_empty());
    assert_eq!(found(&other), expected);
}

/// Being in an empty list is never true, whatever record is asked.
const NONE: [&str; 0] = [];

#[test]
fn a_constant_beside_an_outer_record() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    let of_an_order =
        |o: &Steps<Tested, ObjectVar>| o.events().filter(|_| o.otype().eq("order")).exists();
    let constant = objects.filter(|o| {
        let events = o.events();
        let events = events.filter(|e| o.otype().eq("order").or(e.id().is_in(NONE)));
        events.exists()
    });
    let expected = found(&objects.filter(of_an_order));
    assert!(!expected.is_empty());
    assert_eq!(found(&constant), expected);
}

#[test]
fn a_constant_beside_a_negated_outer_record() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    let constant = objects.filter(|o| {
        let events = o.events();
        let is_order =
            |e: &Steps<Tested, EventVar>| o.otype().eq("order").and(e.objects().at_least(0));
        events.filter(|e| !is_order(e)).exists()
    });
    let expected = found(&objects.filter(|o| (!o.otype().eq("order")).and(o.events().exists())));
    assert!(!expected.is_empty());
    assert_eq!(found(&constant), expected);
}

#[test]
fn a_constant_beside_an_outer_record_for_values() {
    let ocel = log();
    let objects = Query::new(&ocel).objects().with_otype("order");
    let no_price: [i64; 0] = [];
    let constant = objects.filter(|o| {
        let is_order = o.otype().eq("order");
        let prices = o.values::<i64>("price");
        prices.any(|price| is_order.or(price.is_in(no_price)))
    });
    let handles = ocel.otype("order").unwrap().objects();
    let priced = handles.filter(|o| prices(*o).is_some_and(|all| !all.is_empty()));
    let expected: HashSet<_> = priced.map(|o| o.id().to_owned()).collect();
    assert!(!expected.is_empty());
    assert_eq!(found(&constant), expected);
}

#[test]
fn a_constant_beside_a_bound_record() {
    let ocel = log();
    let object = binding::object("object");
    let all = Query::new(&ocel).objects().bind(object).events();
    let constant = all.filter(|e| object.otype().eq("order").or(e.id().is_in(NONE)));
    let orders = Query::new(&ocel).objects().with_otype("order");
    let expected = orders.bind(object).events().collect().unwrap();
    assert!(expected.num_rows() > 0);
    assert_eq!(constant.collect().unwrap(), expected);
}

#[test]
fn names_of_outer_records_are_checked() {
    let ocel = log();
    let nothing = Query::new(&ocel).events().with_id("unknown");
    let typo = nothing.with(|e| e.objects().filter(|_| e.activity().eq("typo")));
    assert!(matches!(
        typo.collect(),
        Err(QueryError::Plan(PlanError::UnknownActivity(_)))
    ));
    let typo = nothing.with(|e| e.objects().filter(|_| e.value("typo").eq(1)));
    assert!(matches!(
        typo.collect(),
        Err(QueryError::Plan(PlanError::UnknownField(_)))
    ));
    let outside = Query::new(&ocel)
        .objects()
        .with(|o| o.reachable(2, |_| o.targets()));
    assert!(matches!(
        outside.collect(),
        Err(QueryError::Plan(PlanError::Invalid(_)))
    ));
}
