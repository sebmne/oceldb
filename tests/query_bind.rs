//! Bound records against nested loops over the handles of the public API.

use std::collections::HashSet;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use oceldb::path::field::integer;
use oceldb::path::{Steps, binding};
use oceldb::query::Log;
use oceldb::{
    DataType, Direction, EffectiveTime, Event, OCEL, Object, Query, Relation, Timestamp, Value,
};

fn at(time: u64) -> Timestamp {
    Timestamp::from_unix_micros(time as i64)
}

/// More events than are followed at once, some with two equal links.
fn log() -> OCEL {
    let mut state = 1u64;
    let mut random = move |below: u64| {
        // The generator of Lehmer, which is random enough here.
        state = state * 48271 % 2147483647;
        state % below
    };
    let mut log = OCEL::builder()
        .event_field("pay", "limit", DataType::Integer)
        .object_field("order", "price", DataType::Integer);
    for i in 0..1500 {
        let id = format!("e{i}");
        let activity = ["pay", "ship"][random(2) as usize];
        log = log.event(&id, activity, at(random(500)));
        if activity == "pay" && random(3) > 0 {
            log = log.event_value(&id, "limit", Value::Integer(random(20) as i64));
        }
    }
    for i in 0..300 {
        let id = format!("o{i}");
        let otype = ["order", "item"][random(2) as usize];
        log = log.object(&id, otype);
        if otype == "order" {
            if random(2) == 0 {
                let price = Value::Integer(random(20) as i64);
                log = log.object_value(&id, "price", EffectiveTime::Initial, price);
            }
            let price = Value::Integer(random(20) as i64);
            log = log.object_value(&id, "price", at(random(500)), price);
        }
    }
    let qualifiers = [None, Some("a"), Some("b")];
    for _ in 0..3000 {
        let (event, object) = (random(1500), random(300));
        let qualifier = qualifiers[random(3) as usize];
        let count = 1 + random(2);
        for _ in 0..count {
            log = log.link(&format!("e{event}"), &format!("o{object}"), qualifier);
        }
    }
    for _ in 0..400 {
        let (source, target) = (random(300), random(300));
        let qualifier = qualifiers[random(3) as usize];
        log = log.relation(&format!("o{source}"), &format!("o{target}"), qualifier);
    }
    log.build().unwrap()
}

/// The rows of a result as text, in any order. Every combination of records
/// has a row of its own, so equal rows are counted.
fn rows<S>(query: &Steps<Log<'_>, S>, columns: &[&str]) -> Vec<Vec<String>> {
    let batch = query.collect().unwrap();
    let column = |name: &&str| -> Vec<String> {
        let column = batch.column_by_name(name).expect(name);
        let text = |value: Option<String>| value.unwrap_or("-".to_owned());
        match column.as_string_opt::<i64>() {
            Some(column) => column.iter().map(|v| text(v.map(str::to_owned))).collect(),
            None => {
                let column = column.as_primitive::<Int64Type>();
                column
                    .iter()
                    .map(|v| text(v.map(|v| v.to_string())))
                    .collect()
            }
        }
    };
    let columns: Vec<Vec<String>> = columns.iter().map(column).collect();
    let row = |i: usize| columns.iter().map(|column| column[i].clone()).collect();
    sorted((0..batch.num_rows()).map(row).collect())
}

fn sorted(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    assert!(!rows.is_empty(), "the case tests something");
    rows.sort_unstable();
    rows
}

fn row<const N: usize>(texts: [&str; N]) -> Vec<String> {
    texts.map(str::to_owned).to_vec()
}

fn objects(event: Event<'_>) -> HashSet<Object<'_>> {
    event.links().map(|l| l.object()).collect()
}

fn events(object: Object<'_>) -> HashSet<Event<'_>> {
    object.links().map(|l| l.event()).collect()
}

fn outgoing(object: Object<'_>) -> impl Iterator<Item = Relation<'_>> {
    object.relations(Direction::Outgoing)
}

fn price(object: Object<'_>, time: Timestamp) -> Option<i64> {
    match object.value_at("price", time).ok()?? {
        Value::Integer(price) => Some(price),
        _ => unreachable!(),
    }
}

fn limit(event: Event<'_>) -> Option<i64> {
    match event.value("limit").ok()?? {
        Value::Integer(limit) => Some(limit),
        _ => unreachable!(),
    }
}

fn shown(value: Option<i64>) -> String {
    value.map_or("-".to_owned(), |value| value.to_string())
}

#[test]
fn payments_and_later_shipments_of_the_same_order() {
    let ocel = log();
    let payment = binding::event("payment");
    let order = binding::object("order");
    let query = Query::new(&ocel)
        .events()
        .with_activity("pay")
        .bind(payment.include("limit"))
        .objects()
        .with_otype("order")
        .bind(order.include_at("price", payment.time()))
        .events()
        .with_activity("ship")
        .filter(|e| e.time().gt(payment.time()))
        .filter(|e| {
            let price = |time| order.value_at(integer("price"), time);
            price(e.time())
                .ge(payment.value(integer("limit")))
                .or(price(payment.time()).is_null())
        });

    let mut expected = Vec::new();
    for p in ocel.events().filter(|e| e.activity().name() == "pay") {
        for o in objects(p)
            .into_iter()
            .filter(|o| o.otype().name() == "order")
        {
            for s in events(o) {
                let above = price(o, s.time())
                    .zip(limit(p))
                    .is_some_and(|(p, l)| p >= l);
                if s.activity().name() == "ship"
                    && s.time() > p.time()
                    && (above || price(o, p.time()).is_none())
                {
                    let values = [shown(limit(p)), shown(price(o, p.time()))];
                    expected.push(row([p.id(), &values[0], o.id(), &values[1], s.id()]));
                }
            }
        }
    }
    let columns = [
        "payment.id",
        "payment.limit",
        "order.id",
        "order.price",
        "id",
    ];
    assert_eq!(rows(&query, &columns), sorted(expected));
}

/// Four bound records. The last filter reads the first ones, also from
/// inside `exists`.
#[test]
fn filters_read_records_that_were_bound_long_before() {
    let ocel = log();
    let first = binding::object("first");
    let event = binding::event("event");
    let link = binding::link("link");
    let query = Query::new(&ocel)
        .objects()
        .bind(first)
        .events()
        .bind(event)
        .links()
        .bind(link)
        .objects()
        .excluding(first)
        .bind("second")
        .filter(|_| link.qualifier().eq("a").and(!event.activity().eq("pay")))
        .without(|o| o.targets().events().matching(event))
        .with(|o| {
            o.events()
                .filter(|e| e.time().gt(event.time()))
                .links()
                .objects()
                .matching(first)
        });

    let mut expected = Vec::new();
    for first in ocel.objects() {
        for event in events(first)
            .into_iter()
            .filter(|e| e.activity().name() != "pay")
        {
            for link in event.links().filter(|l| l.qualifier() == Some("a")) {
                let second = link.object();
                let back = outgoing(second).any(|r| events(r.target()).contains(&event));
                let mut later = events(second)
                    .into_iter()
                    .filter(|e| e.time() > event.time());
                if second != first && !back && later.any(|e| objects(e).contains(&first)) {
                    expected.push(row([first.id(), event.id(), "a", second.id()]));
                }
            }
        }
    }
    let columns = ["first.id", "event.id", "link.qualifier", "second.id"];
    assert_eq!(rows(&query, &columns), sorted(expected));
}

/// Each start has its own reachable objects, and a repeated step can read
/// a bound record.
#[test]
fn repeated_steps_start_at_each_bound_record() {
    let ocel = log();
    let start = binding::object("start");
    let query = Query::new(&ocel).objects().bind(start).reachable(4, |o| {
        o.relations(Direction::Outgoing)
            .filter(|r| r.qualifier().is_not_null())
            .targets()
            .filter(|t| t.otype().eq(start.otype()))
    });

    let mut expected = Vec::new();
    for start in ocel.objects() {
        let mut reached: HashSet<Object> = HashSet::new();
        let mut ends = HashSet::from([start]);
        for _ in 0..4 {
            let steps = ends.into_iter().flat_map(outgoing);
            let steps = steps
                .filter(|r| r.qualifier().is_some())
                .map(|r| r.target());
            ends = steps.filter(|t| t.otype() == start.otype()).collect();
            reached.extend(&ends);
        }
        expected.extend(reached.iter().map(|end| row([start.id(), end.id()])));
    }
    assert_eq!(rows(&query, &["start.id", "id"]), sorted(expected));
}

/// Any price that an object ever had, against the limit of a bound event.
#[test]
fn values_compare_with_a_bound_record() {
    let ocel = log();
    let payment = binding::event("payment");
    let query = Query::new(&ocel)
        .events()
        .bind(payment)
        .objects()
        .filter(|o| {
            o.values(integer("price"))
                .any(|price| price.gt(payment.value(integer("limit"))))
        });

    let mut expected = Vec::new();
    for event in ocel.events() {
        for object in objects(event) {
            let history = object.history("price").into_iter().flatten();
            let mut prices = history.map(|(_, value)| match value {
                Value::Integer(price) => price,
                _ => unreachable!(),
            });
            if limit(event).is_some_and(|limit| prices.any(|price| price > limit)) {
                expected.push(row([event.id(), object.id()]));
            }
        }
    }
    assert_eq!(rows(&query, &["payment.id", "id"]), sorted(expected));
}
