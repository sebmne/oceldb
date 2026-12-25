//! Comparisons between the times of events, against nested loops over the
//! handles of the public API. Many events share their time.

use std::collections::HashSet;
use std::time::Duration;

use arrow_array::cast::AsArray;
use oceldb::expr::field::time;
use oceldb::expr::{Condition, EventVar, ObjectVar, Scalar, Scope, Steps, Tested, binding};
use oceldb::query::Log;
use oceldb::{DataType, Direction, Event, OCEL, Object, Query, Timestamp, Value};

fn at(time: u64) -> Timestamp {
    Timestamp::from_unix_micros(time as i64)
}

/// 400 events at 60 points in time. Some payments are due at another one.
fn log() -> OCEL {
    let mut state = 1u64;
    let mut random = move |below: u64| {
        // The generator of Lehmer, which is random enough here.
        state = state * 48271 % 2147483647;
        state % below
    };
    let mut log = OCEL::builder().event_field("pay", "due", DataType::Time);
    for i in 0..400 {
        let id = format!("e{i}");
        let activity = ["pay", "ship", "pack"][random(3) as usize];
        log = log.event(&id, activity, at(random(60)));
        if activity == "pay" && random(2) == 0 {
            log = log.event_value(&id, "due", Value::Time(at(random(60))));
        }
    }
    for i in 0..150 {
        log = log.object(&format!("o{i}"), ["order", "item"][random(2) as usize]);
    }
    for _ in 0..500 {
        let (event, object) = (random(400), random(150));
        let qualifier = [None, Some("a"), Some("b")][(event + object) as usize % 3];
        log = log.link(&format!("e{event}"), &format!("o{object}"), qualifier);
    }
    for _ in 0..60 {
        let (source, target) = (random(150), random(150));
        log = log.relation(&format!("o{source}"), &format!("o{target}"), None);
    }
    log.build().unwrap()
}

type Path = (
    fn(&Steps<Tested, EventVar>) -> Steps<Scope, EventVar>,
    for<'a> fn(Event<'a>) -> HashSet<Event<'a>>,
);

/// Ways from one event to others.
const PATHS: [Path; 4] = [
    (
        |e| e.objects().events(),
        |e| objects(e).into_iter().flat_map(events).collect(),
    ),
    (
        |e| {
            let targets = e.objects().with_otype("order").targets();
            targets.events().with_activity("ship")
        },
        |e| {
            let orders = objects(e)
                .into_iter()
                .filter(|o| o.otype().name() == "order");
            let events = orders.flat_map(targets).flat_map(events);
            events.filter(|e| e.activity().name() == "ship").collect()
        },
    ),
    (
        |e| e.objects().reachable(2, |o| o.targets()).events(),
        |e| {
            let once: HashSet<_> = objects(e).into_iter().flat_map(targets).collect();
            let twice: HashSet<_> = once.iter().copied().flat_map(targets).collect();
            once.union(&twice).copied().flat_map(events).collect()
        },
    ),
    (|e| e.links().events(), |e| e.links().map(|_| e).collect()),
];

type Comparison = (
    fn(Scalar<Timestamp>, Scalar<Option<Timestamp>>) -> Condition,
    fn(Timestamp, Timestamp) -> bool,
);

const COMPARISONS: [Comparison; 5] = [
    (|a, b| a.lt(b), |a, b| a < b),
    (|a, b| a.le(b), |a, b| a <= b),
    (|a, b| a.gt(b), |a, b| a > b),
    (|a, b| a.ge(b), |a, b| a >= b),
    (|a, b| a.eq(b), |a, b| a == b),
];

fn objects(event: Event<'_>) -> HashSet<Object<'_>> {
    event.links().map(|l| l.object()).collect()
}

fn events(object: Object<'_>) -> HashSet<Event<'_>> {
    object.links().map(|l| l.event()).collect()
}

fn targets(object: Object<'_>) -> impl Iterator<Item = Object<'_>> {
    object.relations(Direction::Outgoing).map(|r| r.target())
}

fn due(event: Event<'_>) -> Option<Timestamp> {
    match event.value("due").ok()?? {
        Value::Time(time) => Some(time),
        _ => unreachable!(),
    }
}

/// The query finds what the test on the handles finds.
#[track_caller]
fn check(
    ocel: &OCEL,
    condition: impl Fn(&Steps<Tested, EventVar>) -> Condition,
    expected: impl Fn(Event<'_>) -> bool,
) -> usize {
    let query = Query::new(ocel).events().filter(condition);
    let batch = query.collect().unwrap();
    let ids = batch.column(0).as_string::<i64>().iter();
    let found: HashSet<_> = ids.map(|id| id.unwrap().to_owned()).collect();
    let expected = ocel.events().filter(|&e| expected(e));
    let expected: HashSet<_> = expected.map(|e| e.id().to_owned()).collect();
    assert_eq!(found, expected);
    found.len()
}

#[test]
fn whether_a_path_leads_to_an_earlier_or_later_event() {
    let ocel = log();
    let mut hits = 0;
    for (path, reached) in PATHS {
        for (compare, holds) in COMPARISONS {
            let with_time = |e: &Steps<Tested, EventVar>| {
                path(e).filter(|f| compare(f.time(), e.time().into()))
            };
            let any = |e: Event<'_>| {
                reached(e)
                    .into_iter()
                    .any(|f: Event| holds(f.time(), e.time()))
            };
            hits += check(&ocel, |e| with_time(e).exists(), any);
            hits += check(&ocel, |e| !with_time(e).exists(), |e| !any(e));
            hits += check(&ocel, |e| with_time(e).at_most(0), |e| !any(e));

            // The same comparison from the other side.
            let swapped = |e: &Steps<Tested, EventVar>| {
                path(e)
                    .filter(|f| compare(e.time(), f.time().into()))
                    .exists()
            };
            hits += check(&ocel, swapped, |e| {
                reached(e).into_iter().any(|f| holds(e.time(), f.time()))
            });

            // More conditions before, next to and after the comparison.
            let more = |e: &Steps<Tested, EventVar>| {
                path(e)
                    .without(|f| f.objects().targets())
                    .filter(|f| {
                        let other = !f.activity().eq("pay");
                        other.and(compare(f.time(), e.time().into()))
                    })
                    .objects()
                    .with_otype("item")
                    .exists()
            };
            hits += check(&ocel, more, |e| {
                reached(e).into_iter().any(|f| {
                    f.activity().name() != "pay"
                        && holds(f.time(), e.time())
                        && objects(f).into_iter().all(|o| targets(o).next().is_none())
                        && objects(f).iter().any(|o| o.otype().name() == "item")
                })
            });

            // A time that can be missing, or that no event of the activity has.
            let missing = |e: &Steps<Tested, EventVar>| {
                path(e)
                    .filter(|f| compare(f.time(), e.value(time("due"))))
                    .exists()
            };
            hits += check(&ocel, missing, |e| {
                let holds = |f: Event| due(e).is_some_and(|due| holds(f.time(), due));
                reached(e).into_iter().any(holds)
            });
        }
    }
    assert!(hits > 1000);
}

/// These look similar, but one event for each start does not decide them.
#[test]
fn questions_that_need_more_than_one_event() {
    let ocel = log();
    for (path, reached) in PATHS {
        // Two events.
        check(
            &ocel,
            |e| path(e).after(e.time()).at_least(2),
            |e| reached(e).iter().filter(|f| f.time() > e.time()).count() >= 2,
        );
        // A window.
        check(
            &ocel,
            |e| {
                let window = path(e).after(e.time());
                window
                    .filter(|f| f.time().lt(e.value(time("due"))))
                    .exists()
            },
            |e| {
                let inside = |f: &Event| f.time() > e.time() && Some(f.time()) < due(e);
                due(e).is_some() && reached(e).iter().any(inside)
            },
        );
        // Another condition that compares with the outer event.
        check(
            &ocel,
            |e| {
                let later = path(e).filter(|f| f.time().ge(e.time()));
                later.filter(|f| f.activity().eq(e.activity())).exists()
            },
            |e| {
                let similar = |f: &Event| f.time() >= e.time() && f.activity() == e.activity();
                reached(e).iter().any(similar)
            },
        );
        // Either of two conditions.
        check(
            &ocel,
            |e| {
                path(e)
                    .filter(|f| f.time().lt(e.time()).or(f.id().eq(e.id())))
                    .exists()
            },
            |e| reached(e).iter().any(|&f| f.time() < e.time() || f == e),
        );
    }
    // The tested event is on both sides.
    check(
        &ocel,
        |e| {
            let late = e
                .objects()
                .events()
                .filter(|f| f.time().gt(f.value(time("due"))));
            late.filter(|_| e.activity().eq("pay")).exists()
        },
        |e| {
            let late = |f: Event| due(f).is_some_and(|due| f.time() > due);
            e.activity().name() == "pay" && objects(e).into_iter().flat_map(events).any(late)
        },
    );
    // Inside a step that is repeated.
    check(
        &ocel,
        |e| {
            let next = e.objects().reachable(3, |o| {
                o.targets().filter(|t| t.events().after(e.time()).exists())
            });
            next.exists()
        },
        |e| {
            let later = |t: Object| events(t).iter().any(|f| f.time() > e.time());
            objects(e).into_iter().flat_map(targets).any(later)
        },
    );
}

/// The path starts at a record further out than the filter it stands in,
/// and the time belongs to yet another one.
#[test]
fn a_time_from_any_filter_around_the_path() {
    let ocel = log();
    let hits = check(
        &ocel,
        |e| {
            let objects = e.objects().filter(|o| {
                let events = o.events().filter(|f| {
                    let from_first = e.objects().targets().events();
                    let from_second = o.targets().events().before(e.time());
                    from_first
                        .after(f.time())
                        .exists()
                        .and(from_second.exists())
                });
                events.exists()
            });
            objects.exists()
        },
        |e| {
            let first: Vec<_> = objects(e)
                .into_iter()
                .flat_map(targets)
                .flat_map(events)
                .collect();
            objects(e).into_iter().any(|o| {
                let earlier = targets(o).flat_map(events).any(|f| f.time() < e.time());
                let later = |f: Event| first.iter().any(|g| g.time() > f.time());
                earlier && events(o).into_iter().any(later)
            })
        },
    );
    assert!(hits > 0);
}

/// Bound records are further out as well.
#[test]
fn a_time_of_a_bound_event() {
    let ocel = log();
    let first = binding::event("first");
    let query: Steps<Log<'_>, _> = Query::new(&ocel)
        .events()
        .with_activity("pay")
        .bind(first)
        .objects()
        .with(|o| o.targets().events().after(first.time()));

    let mut expected = Vec::new();
    for e in ocel.events().filter(|e| e.activity().name() == "pay") {
        for o in objects(e) {
            if targets(o).flat_map(events).any(|f| f.time() > e.time()) {
                expected.push((e.id().to_owned(), o.id().to_owned()));
            }
        }
    }
    let batch = query.collect().unwrap();
    let column = |name| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_string::<i64>()
            .iter()
    };
    let rows = column("first.id").zip(column("id"));
    let mut found: Vec<_> = rows
        .map(|(e, o)| (e.unwrap().to_owned(), o.unwrap().to_owned()))
        .collect();
    found.sort_unstable();
    expected.sort_unstable();
    assert!(!found.is_empty());
    assert_eq!(found, expected);
}

fn micros(micros: u64) -> Duration {
    Duration::from_micros(micros)
}

/// The time of an event moved by some microseconds.
fn moved(event: Event<'_>, by: i64) -> Timestamp {
    Timestamp::from_unix_micros(event.time().as_unix_micros() + by)
}

#[test]
fn times_can_be_moved_on_both_sides() {
    let ocel = log();
    let mut hits = 0;
    for (path, reached) in PATHS {
        for (compare, holds) in COMPARISONS {
            let outer = |e: &Steps<Tested, EventVar>| {
                let earlier = e.time() - micros(7);
                path(e)
                    .filter(|f| compare(f.time(), earlier.into()))
                    .exists()
            };
            hits += check(&ocel, outer, |e| {
                reached(e)
                    .into_iter()
                    .any(|f| holds(f.time(), moved(e, -7)))
            });
            let inner = |e: &Steps<Tested, EventVar>| {
                let later = |f: &Steps<Tested, EventVar>| f.time() + micros(9) - micros(4);
                path(e)
                    .filter(|f| compare(later(f), e.time().into()))
                    .exists()
            };
            hits += check(&ocel, inner, |e| {
                reached(e).into_iter().any(|f| holds(moved(f, 5), e.time()))
            });
            // The same for each pair, and for a time that can be missing.
            let counted = |e: &Steps<Tested, EventVar>| {
                let due = e.value(time("due")) + micros(3);
                path(e)
                    .filter(|f| compare(f.time() - micros(2), due))
                    .at_least(2)
            };
            hits += check(&ocel, counted, |e| {
                let holds = |f: &Event| {
                    due(e).is_some_and(|due| {
                        holds(
                            moved(*f, -2),
                            Timestamp::from_unix_micros(due.as_unix_micros() + 3),
                        )
                    })
                };
                reached(e).iter().filter(|f| holds(f)).count() >= 2
            });
        }
        // A window before the event.
        hits += check(
            &ocel,
            |e| {
                path(e)
                    .before(e.time())
                    .after(e.time() - micros(10))
                    .exists()
            },
            |e| {
                let inside = |f: &Event| f.time() < e.time() && f.time() > moved(e, -10);
                reached(e).iter().any(inside)
            },
        );
    }
    assert!(hits > 1000);
}

#[test]
fn moved_times_reach_the_ends_and_drop_what_is_finer() {
    let ocel = log();
    let all = ocel.events().len();
    let count = |condition: fn(&Steps<Tested, EventVar>) -> Condition| {
        let found = Query::new(&ocel).events().filter(condition).collect();
        found.unwrap().num_rows()
    };
    assert_eq!(count(|e| (e.time() + Duration::MAX).gt(e.time())), all);
    assert_eq!(count(|e| (e.time() - Duration::MAX).lt(e.time())), all);
    assert_eq!(
        count(|e| (e.time() + Duration::from_nanos(999)).eq(e.time())),
        all
    );
    assert_eq!(
        count(|e| (e.time() - Duration::from_nanos(1_000)).eq(e.time())),
        0
    );
}

/// `value_at` and `include_at` take a moved time as well.
#[test]
fn a_value_shortly_before_an_event() {
    let ocel = OCEL::builder()
        .object_field("order", "state", DataType::String)
        .object("o", "order")
        .object_value("o", "state", at(5), Value::String("open"))
        .object_value("o", "state", at(8), Value::String("paid"))
        .event("e", "pay", at(8))
        .link("e", "o", None)
        .build()
        .unwrap();
    let event = binding::event("event");
    let earlier = || event.time() - micros(1);
    let batch = Query::new(&ocel)
        .events()
        .bind(event)
        .objects()
        .filter(|o| o.value_at("state", earlier()).eq("open"))
        .bind(binding::object("order").include_at("state", earlier()))
        .collect()
        .unwrap();
    let states = batch.column_by_name("order.state").unwrap();
    assert_eq!(states.as_string::<i64>().value(0), "open");
}

/// Comparisons leave a range of the links of each object, whatever else is
/// tested on the way.
#[test]
fn windows_between_bound_events() {
    let ocel = log();
    let first = binding::event("first");
    let by = binding::link("by");
    let query = Query::new(&ocel)
        .events()
        .bind(first)
        .links()
        .bind(by)
        .objects()
        .links()
        .filter(|l| !l.qualifier().eq(by.qualifier()))
        .events()
        .filter(|e| !e.activity().eq("pack"))
        .after(first.time() - micros(20))
        .filter(|e| !e.activity().eq(first.activity()))
        .filter(|e| (e.time() - micros(5)).le(first.time()))
        // These are wider and change nothing.
        .after(first.time() - micros(40))
        .before(first.time() + micros(30))
        .bind("second");

    let mut expected = Vec::new();
    for e in ocel.events() {
        for by in e.links() {
            let links = by.object().links();
            let links = links.filter(|l| match (l.qualifier(), by.qualifier()) {
                (Some(a), Some(b)) => a != b,
                _ => false,
            });
            let others: HashSet<_> = links.map(|l| l.event()).collect();
            for f in others {
                let inside = f.time() > moved(e, -20) && moved(f, -5) <= e.time();
                if inside && f.activity().name() != "pack" && f.activity() != e.activity() {
                    expected.push((e.id().to_owned(), f.id().to_owned()));
                }
            }
        }
    }
    let batch = query.collect().unwrap();
    let column = |name| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_string::<i64>()
            .iter()
    };
    let rows = column("first.id").zip(column("second.id"));
    let mut found: Vec<_> = rows
        .map(|(e, f)| (e.unwrap().to_owned(), f.unwrap().to_owned()))
        .collect();
    found.sort_unstable();
    expected.sort_unstable();
    assert!(!found.is_empty());
    assert_eq!(found, expected);
}

/// A repeated step can move forward in time, away from its own start or
/// within a time around the outer event.
#[test]
fn windows_inside_a_repeated_step() {
    let ocel = log();
    let hits = check(
        &ocel,
        |e| {
            let next = e.objects().reachable(3, |o| {
                let soon = o.events().before(e.time() + micros(6)).after(e.time());
                soon.objects()
            });
            next.at_least(3)
        },
        |e| {
            let soon = |f: &Event| f.time() > e.time() && f.time() < moved(e, 6);
            let mut reached: HashSet<Object> = HashSet::new();
            let mut ends = objects(e);
            for _ in 0..3 {
                let events = ends.into_iter().flat_map(events).filter(soon);
                ends = events.flat_map(objects).collect();
                reached.extend(&ends);
            }
            reached.len() >= 3
        },
    );
    assert!(hits > 0);
}

/// The path starts in the inner filter, and the time belongs to the outer
/// one.
#[test]
fn counting_events_after_a_record_further_out() {
    let ocel = log();
    let hits = check(
        &ocel,
        |e| {
            let busy = |o: &Steps<Tested, ObjectVar>| o.events().after(e.time()).at_least(3);
            e.objects().filter(busy).exists()
        },
        |e| {
            let later = |o: Object| events(o).iter().filter(|f| f.time() > e.time()).count();
            objects(e).into_iter().any(|o| later(o) >= 3)
        },
    );
    assert!(hits > 0);
}
