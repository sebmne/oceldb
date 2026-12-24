//! Filters against the same rules on plain sets of record handles.

use std::collections::HashSet;

use oceldb::{
    DataType, Direction, EffectiveTime, Event, Filter, FilterError, Link, OCEL, Object, PlanError,
    Query, Relation, Timestamp, Value,
};

fn at(micros: usize) -> Timestamp {
    Timestamp::from_unix_micros(micros as i64)
}

/// Numbers that look random but are the same in every run.
fn random(seed: usize) -> impl FnMut(usize) -> usize {
    let mut state = seed * 7919 + 13;
    move |below| {
        state = (state * 1_103_515_245 + 12_345) & 0x7fff_ffff;
        (state >> 8) % below
    }
}

/// Some events at the same time, parallel links, records without any
/// connection, and declarations without any record.
fn log(seed: usize) -> OCEL {
    let mut next = random(seed);
    let mut log = OCEL::builder()
        .otype("unused")
        .event_field("pay", "amount", DataType::Integer)
        .object_field("order", "status", DataType::String);
    for i in 0..12 {
        let id = format!("o{i}");
        log = log.object(&id, ["order", "item", "box"][i % 3]);
        if i % 3 == 0 {
            let status = ["open", "paid", "closed"].map(Value::String);
            log = log.object_value(&id, "status", EffectiveTime::Initial, status[next(3)]);
            log = log.object_value(&id, "status", at(5), status[next(3)]);
            log = log.object_value(&id, "status", at(5), status[next(3)]);
        }
    }
    for i in 0..30 {
        let id = format!("e{i}");
        let activity = ["ship", "pay", "pack", "cancel"][next(4)];
        log = log.event(&id, activity, at(next(12)));
        if activity == "pay" && next(3) > 0 {
            log = log.event_value(&id, "amount", Value::Integer(next(100) as i64));
        }
        for _ in 0..next(4) {
            let object = format!("o{}", next(11));
            log = log.link(&id, &object, [None, Some("a"), Some("b")][next(3)]);
        }
    }
    for _ in 0..9 {
        let ends = [next(11), next(11)].map(|i| format!("o{i}"));
        log = log.relation(&ends[0], &ends[1], [None, Some("a")][next(2)]);
    }
    log.build().unwrap()
}

/// The records that are left of a log.
#[derive(Clone)]
struct Left<'a> {
    events: HashSet<Event<'a>>,
    objects: HashSet<Object<'a>>,
    links: HashSet<Link<'a>>,
    relations: HashSet<Relation<'a>>,
}

impl<'a> Left<'a> {
    fn whole(ocel: &'a OCEL) -> Self {
        let outgoing = |o: Object<'a>| o.relations(Direction::Outgoing);
        Self {
            events: ocel.events().collect(),
            objects: ocel.objects().collect(),
            links: ocel.events().flat_map(|e| e.links()).collect(),
            relations: ocel.objects().flat_map(outgoing).collect(),
        }
    }

    fn keep_events(&mut self, test: impl Fn(&Self, Event<'a>) -> bool) {
        let before = self.clone();
        self.events.retain(|&e| test(&before, e));
        self.links.retain(|l| self.events.contains(&l.event()));
    }

    fn keep_objects(&mut self, test: impl Fn(&Self, Object<'a>) -> bool) {
        let before = self.clone();
        self.objects.retain(|&o| test(&before, o));
        let objects = &self.objects;
        self.links.retain(|l| objects.contains(&l.object()));
        self.relations
            .retain(|r| objects.contains(&r.source()) && objects.contains(&r.target()));
    }

    fn events_of(&self, object: Object<'a>) -> HashSet<Event<'a>> {
        let links = self.links.iter().filter(|l| l.object() == object);
        links.map(|l| l.event()).collect()
    }

    fn objects_of(&self, event: Event<'a>) -> HashSet<Object<'a>> {
        let links = self.links.iter().filter(|l| l.event() == event);
        links.map(|l| l.object()).collect()
    }

    /// All objects that share events with this one, also over others.
    fn component(&self, object: Object<'a>) -> HashSet<Object<'a>> {
        let mut found = HashSet::from([object]);
        let mut new = vec![object];
        while let Some(object) = new.pop() {
            for event in self.events_of(object) {
                new.extend(
                    self.objects_of(event)
                        .into_iter()
                        .filter(|&o| found.insert(o)),
                );
            }
        }
        found
    }

    fn remove_loose(&mut self) {
        self.events = self.links.iter().map(|l| l.event()).collect();
        let ends = self.relations.iter().flat_map(|r| [r.source(), r.target()]);
        self.objects = self.links.iter().map(|l| l.object()).chain(ends).collect();
    }

    /// Everything that can be read of these records, in the order of the log.
    fn text(&self, ocel: &'a OCEL) -> Vec<String> {
        let mut text = Vec::new();
        for a in ocel.activities() {
            text.push(format!("{} {:?}", a.name(), fields(a.fields())));
        }
        for t in ocel.otypes() {
            text.push(format!("{} {:?}", t.name(), fields(t.fields())));
        }
        for e in ocel.events().filter(|e| self.events.contains(e)) {
            let amount = e.value("amount").ok();
            let name = e.activity().name();
            text.push(format!("{} {name} {:?} {amount:?}", e.id(), e.time()));
            for l in e.links().filter(|l| self.links.contains(l)) {
                text.push(format!("  {} {:?}", l.object().id(), l.qualifier()));
            }
        }
        for o in ocel.objects().filter(|o| self.objects.contains(o)) {
            let status = o.history("status").map(Vec::from_iter).ok();
            text.push(format!("{} {} {status:?}", o.id(), o.otype().name()));
            let relations = o.relations(Direction::Outgoing);
            for r in relations.filter(|r| self.relations.contains(r)) {
                text.push(format!("  {} {:?}", r.target().id(), r.qualifier()));
            }
        }
        text
    }
}

fn fields<'a>(fields: impl Iterator<Item = oceldb::Field<'a>>) -> Vec<(&'a str, DataType)> {
    fields.map(|f| (f.name(), f.data_type())).collect()
}

fn is_activity(event: Event, name: &str) -> bool {
    event.activity().name() == name
}

fn is_otype(object: Object, name: &str) -> bool {
    object.otype().name() == name
}

/// A rule, and what it does to the records that are left.
type Case = (fn(&Filter<'static>) -> Filter<'static>, fn(&mut Left<'_>));

const CASES: &[Case] = &[
    (
        |f| f.remove_activities(["cancel"]),
        |left| left.keep_events(|_, e| !is_activity(e, "cancel")),
    ),
    (
        |f| f.keep_activities(["pay", "ship"]),
        |left| left.keep_events(|_, e| is_activity(e, "pay") || is_activity(e, "ship")),
    ),
    (
        |f| f.keep_otypes(["order", "item"]),
        |left| left.keep_objects(|_, o| !is_otype(o, "box")),
    ),
    (
        |f| f.remove_otypes(["item"]),
        |left| left.keep_objects(|_, o| !is_otype(o, "item")),
    ),
    (
        |f| f.keep(|log| log.events().during(at(3)..at(9))),
        |left| left.keep_events(|_, e| (at(3)..at(9)).contains(&e.time())),
    ),
    // The payments that are known to be small are removed, but not those
    // without an amount.
    (
        |f| f.remove(|log| log.events().filter(|e| e.value("amount").lt(50))),
        |left| {
            left.keep_events(
                |_, e| !matches!(e.value("amount"), Ok(Some(Value::Integer(v))) if v < 50),
            )
        },
    ),
    // Only events and links that are left count.
    (
        |f| f.keep(|log| log.objects().filter(|o| o.events().at_least(2))),
        |left| left.keep_objects(|left, o| left.events_of(o).len() >= 2),
    ),
    (
        |f| f.keep(|log| log.events().filter(|e| e.links().at_most(1))),
        |left| {
            left.keep_events(|left, e| left.links.iter().filter(|l| l.event() == e).count() <= 1)
        },
    ),
    // Orders without a payment are removed, objects of other types stay.
    (
        |f| {
            f.remove(|log| {
                log.objects().filter(|o| {
                    let payments = o.events().with_activity("pay");
                    o.otype().eq("order").and(!payments.exists())
                })
            })
        },
        |left| {
            left.keep_objects(|left, o| {
                !is_otype(o, "order") || left.events_of(o).iter().any(|&e| is_activity(e, "pay"))
            })
        },
    ),
    // The first events of each order.
    (
        |f| {
            f.keep(|log| {
                log.events().filter(|e| {
                    let orders = e.objects().with_otype("order");
                    orders.without(|o| o.events().before(e.time())).exists()
                })
            })
        },
        |left| {
            left.keep_events(|left, e| {
                let is_first = |o| {
                    left.events_of(o)
                        .iter()
                        .all(|other| other.time() >= e.time())
                };
                let mut objects = left.objects_of(e).into_iter();
                objects.any(|o| is_otype(o, "order") && is_first(o))
            })
        },
    ),
    // Everything that is connected to a payment.
    (
        |f| {
            f.keep(|log| {
                log.objects().filter(|o| {
                    let connected = o.reachable(usize::MAX, |o| o.events().objects());
                    connected.events().with_activity("pay").exists()
                })
            })
        },
        |left| {
            left.keep_objects(|left, o| {
                let mut events = left
                    .component(o)
                    .into_iter()
                    .flat_map(|o| left.events_of(o));
                events.any(|e| is_activity(e, "pay"))
            })
        },
    ),
    // Objects of these types do not belong to these events.
    (
        |f| {
            f.remove(|log| {
                log.events().links().filter(|l| {
                    let is_shipment = l.events().with_activity("ship").exists();
                    is_shipment.and(l.objects().with_otype("item").exists())
                })
            })
        },
        |left| {
            left.links
                .retain(|l| !is_activity(l.event(), "ship") || !is_otype(l.object(), "item"));
        },
    ),
    (
        |f| f.remove(|log| log.events().links().filter(|l| l.qualifier().eq("a"))),
        |left| left.links.retain(|l| l.qualifier() != Some("a")),
    ),
    (
        |f| {
            f.keep(|log| {
                log.events()
                    .links()
                    .filter(|l| l.objects().events().at_least(3))
            })
        },
        |left| {
            let before = left.clone();
            left.links
                .retain(|l| before.events_of(l.object()).len() >= 3);
        },
    ),
    (
        |f| {
            f.keep(|log| {
                log.objects()
                    .relations(Direction::Outgoing)
                    .filter(|r| r.qualifier().eq("a"))
            })
        },
        |left| left.relations.retain(|r| r.qualifier() == Some("a")),
    ),
    (
        |f| {
            f.remove(|log| {
                log.objects()
                    .relations(Direction::Outgoing)
                    .filter(|r| r.sources().with(|o| o.sources()).exists())
            })
        },
        |left| {
            let targets: HashSet<_> = left.relations.iter().map(|r| r.target()).collect();
            left.relations.retain(|r| !targets.contains(&r.source()));
        },
    ),
];

/// Applies the rules with these numbers, one after the other.
fn check(ocel: &'static OCEL, rules: &[usize]) {
    let (mut filter, mut left) = (Filter::new(ocel), Left::whole(ocel));
    for &rule in rules {
        let (add, apply) = CASES[rule];
        filter = add(&filter);
        apply(&mut left);
    }
    left.remove_loose();
    let result = filter.collect().unwrap();
    let found = Left::whole(&result).text(&result);
    assert_eq!(found, left.text(ocel), "rules {rules:?}");
}

/// Filters borrow their log, and a table of rules needs one lifetime.
fn leaked(seed: usize) -> &'static OCEL {
    Box::leak(Box::new(log(seed)))
}

#[test]
fn no_rule_removes_only_loose_records() {
    let ocel = leaked(1);
    let whole = Left::whole(ocel);
    let mut connected = whole.clone();
    connected.remove_loose();
    assert!(connected.events.len() < whole.events.len());
    assert!(connected.objects.len() < whole.objects.len());
    check(ocel, &[]);
}

#[test]
fn every_rule_alone_and_before_every_other() {
    let ocel = leaked(2);
    for first in 0..CASES.len() {
        check(ocel, &[first]);
        for second in 0..CASES.len() {
            check(ocel, &[first, second]);
        }
    }
}

#[test]
fn long_chains_of_rules() {
    for seed in 3..15 {
        let (ocel, mut next) = (leaked(seed), random(seed));
        for _ in 0..10 {
            check(ocel, &[0; 4].map(|_| next(CASES.len())));
        }
    }
}

#[test]
fn an_object_with_only_a_relation_is_not_loose() {
    let ocel = OCEL::builder()
        .object("o1", "order")
        .object("i1", "item")
        .object("i2", "item")
        .object("i3", "item")
        .event("e1", "pay", at(1))
        .link("e1", "o1", None)
        .relation("o1", "i1", None)
        .relation("i2", "i2", None)
        .build()
        .unwrap();
    let ids = |filter: Filter| {
        let ocel = filter.collect().unwrap();
        ocel.objects()
            .map(|o| o.id().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(Filter::new(&ocel)), ["o1", "i1", "i2"]);
    // i1 loses its only relation together with the order.
    assert_eq!(
        ids(Filter::new(&ocel).remove(|log| log.objects().with_otypes(["order"]))),
        ["i2"]
    );
}

#[test]
fn a_filter_stays_as_it_is_and_its_result_is_a_log_of_its_own() {
    let ocel = log(1);
    let count = |ocel: &OCEL| (ocel.events().len(), ocel.objects().len());
    let all = Filter::new(&ocel);
    let before = count(&all.collect().unwrap());
    let paid = all
        .keep(|log| log.events().with_activities(["pay"]))
        .collect()
        .unwrap();
    assert_eq!(count(&all.collect().unwrap()), before);
    drop(ocel);
    assert!(paid.events().len() > 0 && paid.events().all(|e| is_activity(e, "pay")));
    // The result can be queried and filtered again.
    let events = Query::new(&paid).events().collect().unwrap();
    assert_eq!(events.num_rows(), paid.events().len());
    let nothing = Filter::new(&paid).remove(|log| log.events().with_activities(["pay"]));
    let nothing = nothing.remove(|log| {
        log.objects()
            .relations(Direction::Outgoing)
            .filter(|r| r.sources().exists())
    });
    assert_eq!(count(&nothing.collect().unwrap()), (0, 0));
}

#[test]
fn a_constant_beside_an_outer_record() {
    let ocel = log(1);
    let none: [&str; 0] = [];
    let constant = Filter::new(&ocel).keep(|log| {
        log.objects().filter(|o| {
            let events = o.events();
            let events = events.filter(|e| o.otype().eq("order").or(e.id().is_in(none)));
            events.exists()
        })
    });
    let orders = Filter::new(&ocel).keep(|log| {
        log.objects()
            .filter(|o| o.otype().eq("order").and(o.events().exists()))
    });
    let text = |filter: Filter| {
        let left = filter.collect().unwrap();
        Left::whole(&left).text(&left)
    };
    assert_eq!(text(constant), text(orders));
}

#[test]
fn a_filtered_log_can_be_kept() {
    let ocel = log(1);
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("paid");
    let filter = Filter::new(&ocel).keep(|log| log.events().with_activities(["pay"]));
    let written = filter.write(&dir).unwrap();
    let expected = Left::whole(&written).text(&written);
    drop(written);
    let opened = OCEL::open(&dir).unwrap();
    assert_eq!(Left::whole(&opened).text(&opened), expected);
    assert!(matches!(filter.write(&dir), Err(FilterError::Build(_))));
}

#[test]
fn invalid_conditions_are_errors_even_if_nothing_is_left() {
    let ocel = log(1);
    let nothing = Filter::new(&ocel).keep(|log| log.events().with_activities([""; 0]));
    let error = |filter: Filter| match filter.collect() {
        Err(FilterError::Plan(error)) => error,
        other => panic!("{other:?}"),
    };
    assert!(matches!(
        error(nothing.remove(|log| log.events().with_activities(["typo"]))),
        PlanError::UnknownActivity(name) if name == "typo"
    ));
    assert!(matches!(
        error(nothing.keep(|log| log.objects().with_otypes(["typo"]))),
        PlanError::UnknownOType(name) if name == "typo"
    ));
    assert!(matches!(
        error(nothing.keep(|log| log.events().filter(|e| e.value("typo").eq(1)))),
        PlanError::UnknownField(name) if name == "typo"
    ));
    assert!(matches!(
        error(nothing.keep(|log| log.objects().filter(|o| o.events().activity().eq("pay")))),
        PlanError::Invalid(_)
    ));
}
