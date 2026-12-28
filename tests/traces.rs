//! Traces and what follows directly in them, by handles, queries and filters.

use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use oceldb::expr::{EventVar, ObjectVar, Steps, Tested, Traces, binding};
use oceldb::filter::{FilterError, Left};
use oceldb::query::Log;
use oceldb::{
    DataType, Event, Filter, OCEL, Object, PlanError, Query, QueryError, Timestamp, Trace, Value,
};

fn at(micros: i64) -> Timestamp {
    Timestamp::from_unix_micros(micros)
}

/// Two orders with parallel links and events at the same time, an item that
/// takes part in both, and an object without events.
fn log() -> OCEL {
    OCEL::builder()
        .event_field("pay", "amount", DataType::Integer)
        .object("o1", "order")
        .object("o2", "order")
        .object("i1", "item")
        .object("lonely", "item")
        .event("e1", "place", at(0))
        .event("e2", "confirm", at(10))
        .event("e3", "place", at(20))
        // Recorded in this order.
        .event("e5", "confirm", at(30))
        .event("e4", "pay", at(30))
        .event("e6", "remind", at(40))
        .event("e7", "pay", at(50))
        .event_value("e4", "amount", Value::Integer(5))
        .link("e1", "o1", None)
        .link("e2", "o1", Some("a"))
        .link("e2", "o1", Some("b"))
        .link("e4", "o1", None)
        .link("e3", "o2", None)
        .link("e5", "o2", None)
        .link("e6", "o2", None)
        .link("e7", "o2", None)
        .link("e5", "i1", None)
        .link("e4", "i1", None)
        .build()
        .unwrap()
}

/// Many links between few records, and many events at the same time.
fn dense(seed: u64) -> OCEL {
    let mut state = seed + 1;
    let mut random = |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) % n
    };
    let mut log = OCEL::builder();
    for activity in ["a", "b", "c"] {
        log = log.activity(activity);
    }
    for i in 0..8 {
        log = log.object(&format!("o{i}"), ["order", "item"][random(2) as usize]);
    }
    for i in 0..12 {
        let activity = ["a", "b", "c"][random(3) as usize];
        log = log.event(&format!("e{i}"), activity, at(random(5) as i64));
    }
    for _ in 0..40 {
        let (e, o) = (format!("e{}", random(12)), format!("o{}", random(8)));
        log = log.link(&e, &o, None);
    }
    log.build().unwrap()
}

fn trace<'a>(object: Object<'a>) -> Vec<&'a str> {
    object.trace().map(|event| event.id()).collect()
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Vec<Option<&'a str>> {
    let column = batch.column_by_name(name).unwrap();
    column.as_string::<i64>().iter().collect()
}

/// The IDs of the records, in order.
fn ids<S>(steps: &Steps<Log<'_>, S>) -> Vec<String> {
    let batch = steps.collect().unwrap();
    let mut ids: Vec<_> = column(&batch, "id")
        .into_iter()
        .map(|id| id.unwrap().to_owned())
        .collect();
    ids.sort_unstable();
    ids
}

/// The IDs of these objects, in order.
fn sorted<'a>(objects: impl Iterator<Item = Object<'a>>) -> Vec<String> {
    let mut ids: Vec<_> = objects.map(|object| object.id().to_owned()).collect();
    ids.sort_unstable();
    ids
}

/// The texts of every row, in order.
fn rows<S>(steps: &Steps<Log<'_>, S>) -> Vec<Vec<String>> {
    let batch = steps.collect().unwrap();
    let schema = batch.schema();
    let names = schema.fields().iter().map(|field| field.name().as_str());
    let columns: Vec<_> = names
        .filter(|name| !name.ends_with("time"))
        .map(|name| column(&batch, name))
        .collect();
    let text = |value: Option<&str>| value.unwrap().to_owned();
    let mut rows: Vec<Vec<_>> = (0..batch.num_rows())
        .map(|i| columns.iter().map(|column| text(column[i])).collect())
        .collect();
    rows.sort_unstable();
    rows
}

fn object<'a>(ocel: &'a OCEL, id: &str) -> Steps<Log<'a>, ObjectVar> {
    Query::new(ocel).objects().with_id(id)
}

type Arrow<'a> = (&'a str, Option<&'a str>, Option<&'a str>);

fn graph(batch: &RecordBatch) -> Vec<(Arrow<'_>, i64)> {
    let count = batch.column_by_name("count").unwrap();
    let count = count.as_primitive::<Int64Type>().values();
    let [otype, source, target] = ["otype", "source", "target"].map(|name| column(batch, name));
    (0..batch.num_rows())
        .map(|i| ((otype[i].unwrap(), source[i], target[i]), count[i]))
        .collect()
}

#[test]
fn a_trace_has_each_event_once_in_the_order_of_the_log() {
    let ocel = log();
    let trace = |id| trace(ocel.object(id).unwrap());
    assert_eq!(trace("o1"), ["e1", "e2", "e4"]);
    assert_eq!(trace("i1"), ["e5", "e4"]);
    assert_eq!(trace("lonely"), [""; 0]);
}

#[test]
fn a_trace_can_be_read_from_both_ends() {
    for ocel in (0..30).map(dense) {
        for object in ocel.objects() {
            let forward: Vec<_> = object.trace().collect();
            let mut back: Vec<_> = object.trace().rev().collect();
            back.reverse();
            assert_eq!(back, forward);
            assert_eq!(object.trace().last(), forward.last().copied());
            // Both ends meet, and no event is on both sides.
            let (mut trace, mut found) = (object.trace(), Vec::new());
            while let Some(event) = trace.next() {
                found.push(event);
                found.extend(trace.next_back());
            }
            found.sort_unstable_by_key(|event| event.index());
            assert_eq!(found, forward);
        }
    }
}

/// The IDs of the first event, of the last one and of the ends of all pairs.
fn seen(traces: &Traces<Log<'_>>) -> [Vec<String>; 4] {
    let pairs = traces.pairs();
    [
        ids(&traces.first()),
        ids(&traces.last()),
        ids(&pairs.sources()),
        ids(&pairs.targets()),
    ]
}

#[test]
fn a_time_cuts_off_the_same_events_everywhere() {
    for ocel in (0..30).map(dense) {
        for handle in ocel.objects() {
            let all: Vec<_> = handle.trace().collect();
            let steps = object(&ocel, handle.id()).traces();
            let check = |trace: Trace<'_>, traces: Traces<Log<'_>>, keep: &dyn Fn(i64) -> bool| {
                let is_kept = |e: &Event<'_>| keep(e.time().as_unix_micros());
                let expected: Vec<_> = all.iter().copied().filter(is_kept).collect();
                assert_eq!(trace.collect::<Vec<_>>(), expected);
                let ids = |events: &[Event<'_>]| {
                    let mut ids: Vec<_> = events.iter().map(|e| e.id().to_owned()).collect();
                    ids.sort_unstable();
                    ids
                };
                let n = expected.len();
                let expected = [
                    &expected[..n.min(1)],
                    &expected[n.saturating_sub(1)..],
                    &expected[..n.saturating_sub(1)],
                    &expected[n.min(1)..],
                ];
                assert_eq!(seen(&traces), expected.map(ids));
            };
            for t in -1..6 {
                let time = at(t);
                check(handle.trace().before(time), steps.before(time), &|x| x < t);
                check(handle.trace().after(time), steps.after(time), &|x| x > t);
                for end in -1..6 {
                    let until = at(end);
                    let sides = [
                        (Bound::Included(time), Bound::Excluded(until)),
                        (Bound::Excluded(time), Bound::Included(until)),
                        (Bound::Unbounded, Bound::Included(until)),
                        (Bound::Included(time), Bound::Unbounded),
                    ];
                    for range in sides {
                        let (trace, traces) = (handle.trace(), steps.during(range));
                        check(trace.during(range), traces, &|x| range.contains(&at(x)));
                    }
                }
            }
        }
    }
}

#[test]
fn the_time_of_a_trace_can_come_from_another_record() {
    let ocel = log();
    let events = Query::new(&ocel).events();
    // The event before e4 is e2 for the order, and there is none for the item.
    let confirmed = events.with(|e| {
        let before = e.objects().traces().before(e.time());
        before.last().with_activity("confirm")
    });
    assert_eq!(ids(&confirmed), ["e4", "e6"]);
    // Within 20 microseconds, another event of an object of the event follows.
    let soon = events.with(|e| {
        let end = e.time() + Duration::from_micros(20);
        let traces = e.objects().traces();
        traces.after(e.time()).before(end).first()
    });
    assert_eq!(ids(&soon), ["e1", "e3", "e5", "e6"]);
    // The range has the event itself and those at both of its ends. For the
    // item, e5 is at the time of e4.
    let soon = events.with(|e| {
        let end = e.time() + Duration::from_micros(20);
        e.objects().traces().during(e.time()..=end).nth(1)
    });
    assert_eq!(ids(&soon), ["e1", "e2", "e3", "e4", "e5", "e6"]);
    // In a rule of a filter as well. The other filters of the trace still count.
    let kept = Filter::new(&ocel).keep(|log| {
        log.objects().filter(|o| {
            let paid = o.trace().filter(|e| e.activity().eq("pay"));
            paid.before(at(50)).last().exists()
        })
    });
    let kept = kept.collect().unwrap();
    let kept: Vec<_> = kept.objects().map(|o| o.id()).collect();
    assert_eq!(kept, ["o1", "i1"]);
}

#[test]
fn queries_find_the_same_as_the_handles() {
    for ocel in (0..30).map(dense) {
        for handle in ocel.objects() {
            let trace: Vec<_> = handle.trace().collect();
            let steps = object(&ocel, handle.id());
            let found = |event: Steps<Log<'_>, EventVar>| ids(&event).pop();
            let expected = |n: Option<usize>| Some(trace.get(n?)?.id().to_owned());

            let traces = steps.traces();
            assert_eq!(found(traces.first()), expected(Some(0)));
            assert_eq!(found(traces.last()), expected(trace.len().checked_sub(1)));
            for n in [0, 1, 2, trace.len(), usize::MAX] {
                assert_eq!(found(traces.nth(n)), expected(Some(n)));
            }

            let pairs = traces.pairs().collect().unwrap();
            let (sources, targets) = (column(&pairs, "source.id"), column(&pairs, "target.id"));
            let mut pairs: Vec<_> = sources.into_iter().zip(targets).collect();
            pairs.sort_unstable();
            let id = |i: usize| Some(trace[i].id());
            let mut expected: Vec<_> = (1..trace.len()).map(|i| (id(i - 1), id(i))).collect();
            expected.sort_unstable();
            assert_eq!(pairs, expected);

            let activity = |i: usize| trace[i].activity().name();
            for (a, b) in ["a", "b", "c"]
                .into_iter()
                .flat_map(|a| [(a, "a"), (a, "b")])
            {
                let is_pair = |i: usize, j: usize| activity(i) == a && activity(j) == b;
                let directly = steps.filter(|o| o.directly_follows(a, b));
                let expected = (1..trace.len()).any(|j| is_pair(j - 1, j));
                assert_eq!(!ids(&directly).is_empty(), expected);
                let eventually = steps.filter(|o| o.eventually_follows(a, b));
                let expected = (1..trace.len()).any(|j| (0..j).any(|i| is_pair(i, j)));
                assert_eq!(!ids(&eventually).is_empty(), expected);
            }
        }
    }
}

#[test]
fn pairs_have_the_columns_of_their_records() {
    let ocel = log();
    let pairs = object(&ocel, "i1").traces().pairs();
    let columns = |batch: &RecordBatch| -> Vec<String> {
        let schema = batch.schema();
        schema.fields().iter().map(|f| f.name().clone()).collect()
    };
    let batch = pairs.collect().unwrap();
    let names = [
        "object.id",
        "object.otype",
        "source.id",
        "source.activity",
        "source.time",
        "target.id",
        "target.activity",
        "target.time",
    ];
    assert_eq!(columns(&batch), names);
    let row = names.map(|name| match name.ends_with("time") {
        true => None,
        false => column(&batch, name)[0],
    });
    let expected = ["i1", "item", "e5", "confirm", "", "e4", "pay", ""];
    assert_eq!(row, expected.map(|text| (!text.is_empty()).then_some(text)));

    // One row for each pair, together with each object of its target.
    let bound = pairs.bind("step").targets().objects().collect().unwrap();
    let names = names.map(|name| format!("step.{name}"));
    assert_eq!(columns(&bound)[..8], names);
    assert_eq!(columns(&bound)[8..], ["id", "otype"]);
    assert_eq!(bound.num_rows(), 2);
    let empty = object(&ocel, "lonely").traces().pairs().collect().unwrap();
    assert_eq!((empty.num_rows(), empty.num_columns()), (0, 8));
}

#[test]
fn a_condition_reads_both_events_of_a_pair() {
    let ocel = log();
    let pairs = Query::new(&ocel).objects().traces().pairs();
    let wait = Duration::from_micros(15);
    let slow = pairs.filter(|p| p.target().time().gt(p.source().time() + wait));
    assert_eq!(ids(&slow.sources()), ["e2"]);
    assert_eq!(ids(&slow.targets()), ["e4"]);

    let paid = pairs.filter(|p| p.target().value("amount").eq(5));
    assert_eq!(ids(&paid.sources()), ["e2", "e5"]);
    let other = pairs.filter(|p| !p.source().activity().is_in(["place", "confirm"]));
    assert_eq!(ids(&other.sources()), ["e6"]);
    // Paths can continue from both events.
    let shared = pairs.filter(|p| p.source().objects().exactly(2));
    assert_eq!(ids(&shared.targets()), ["e4", "e6"]);
    let from_first = pairs.with(|p| p.source().with_id("e1"));
    assert_eq!(ids(&from_first.targets()), ["e2"]);
}

#[test]
fn a_pair_leads_back_to_its_object() {
    let ocel = log();
    let pairs = Query::new(&ocel).objects().traces().pairs();
    // Only the order o2 goes from e5 to e6, although the item takes part in e5.
    let reminded = pairs.filter(|p| p.target().activity().eq("remind"));
    assert_eq!(ids(&reminded.objects()), ["o2"]);
    assert_eq!(ids(&reminded.sources().objects()), ["i1", "o2"]);
    // The query goes on from there.
    assert_eq!(ids(&reminded.objects().traces().first()), ["e3"]);

    let of_items = pairs.filter(|p| p.object().otype().eq("item"));
    assert_eq!(ids(&of_items.targets()), ["e4"]);
    let not_o1 = pairs.filter(|p| !p.object().id().is_in(["o1", "x"]));
    assert_eq!(ids(&not_o1.objects()), ["i1", "o2"]);
    let paid = pairs.filter(|p| p.object().events().exactly(4));
    assert_eq!(ids(&paid.objects()), ["o2"]);
}

#[test]
fn a_condition_reads_the_values_of_the_object_of_a_pair() {
    let ocel = OCEL::builder()
        .object_field("order", "status", DataType::String)
        .object("o1", "order")
        .object("o2", "order")
        .object("i1", "item")
        .object_value("o1", "status", at(0), Value::String("open"))
        .object_value("o1", "status", at(20), Value::String("paid"))
        .object_value("o2", "status", at(0), Value::String("open"))
        .event("e1", "place", at(10))
        .event("e2", "pay", at(20))
        .link("e1", "o1", None)
        .link("e2", "o1", None)
        .link("e1", "o2", None)
        .link("e2", "o2", None)
        .link("e1", "i1", None)
        .link("e2", "i1", None)
        .build()
        .unwrap();
    let pairs = Query::new(&ocel).objects().traces().pairs();
    // The status of the object when the pair ends.
    let paid = pairs.filter(|p| p.object().value_at("status", p.target().time()).eq("paid"));
    assert_eq!(ids(&paid.objects()), ["o1"]);
    // The type of i1 does not declare the attribute, so its answer is unknown.
    let never = pairs.filter(|p| !p.object().values("status").any(|v| v.eq("paid")));
    assert_eq!(ids(&never.objects()), ["o2"]);
}

#[test]
fn a_filtered_trace_is_the_trace_without_the_other_events() {
    for ocel in (0..30).map(dense) {
        let left = Filter::new(&ocel).remove_activities(["b"]);
        let left = left.collect().unwrap();
        let traces = Query::new(&ocel).objects().traces();
        let traces = traces.filter(|e| !e.activity().eq("b"));
        let expected = Query::new(&left).objects().traces();

        assert_eq!(ids(&traces.first()), ids(&expected.first()));
        assert_eq!(ids(&traces.last()), ids(&expected.last()));
        for n in 0..4 {
            assert_eq!(ids(&traces.nth(n)), ids(&expected.nth(n)));
        }
        assert_eq!(rows(&traces.pairs()), rows(&expected.pairs()));
        // Conditions, further steps and kept records see the same pairs.
        let [found, expected] = [traces, expected].map(|traces| {
            let pairs = traces.pairs().filter(|p| {
                let is_late = p.target().time().gt(at(1));
                is_late.and(p.source().activity().eq("a"))
            });
            (rows(&pairs), rows(&pairs.bind("step").targets()))
        });
        assert_eq!(found, expected);
    }
}

#[test]
fn a_filtered_trace_skips_events_in_between() {
    let ocel = log();
    let traces = object(&ocel, "o2").traces();
    let waits = traces.filter(|e| e.activity().is_in(["confirm", "pay"]));
    assert_eq!(ids(&waits.pairs().sources()), ["e5"]);
    assert_eq!(ids(&waits.pairs().targets()), ["e7"]);
    assert_eq!(ids(&waits.nth(1)), ["e7"]);
    // Every filter leaves less. The trace before it stays the same.
    let paid = waits.filter(|e| e.objects().exactly(1));
    assert_eq!(ids(&paid.first()), ["e7"]);
    assert_eq!(paid.pairs().collect().unwrap().num_rows(), 0);
    assert_eq!(traces.pairs().collect().unwrap().num_rows(), 3);
}

#[test]
fn a_filter_of_a_trace_reads_the_records_around_it() {
    let ocel = log();
    let last_before = |e: &Steps<Tested, EventVar>| {
        let traces = e.objects().traces();
        traces.filter(|f| f.time().lt(e.time())).last()
    };
    // The event before e4 is e2 for the order, and there is none for the item.
    let events = Query::new(&ocel).events();
    let after_confirmation = events.with(|e| last_before(e).with_activity("confirm"));
    assert_eq!(ids(&after_confirmation), ["e4", "e6"]);

    // So do the pairs of such a trace, in a condition and after a kept record.
    let step_before = |e: &Steps<Tested, EventVar>| {
        let traces = e.objects().traces();
        let pairs = traces.filter(|f| f.time().lt(e.time())).pairs();
        pairs.filter(|p| p.target().time().ge(at(30)))
    };
    assert_eq!(ids(&events.with(step_before)), ["e6", "e7"]);
    let event = binding::event("event");
    let traces = events.with_id("e6").bind(event).objects().traces();
    let pairs = traces.filter(|f| f.time().lt(event.time())).pairs();
    let batch = pairs.collect().unwrap();
    assert_eq!(column(&batch, "event.id"), [Some("e6")]);
    assert_eq!(column(&batch, "source.id"), [Some("e3")]);
    assert_eq!(column(&batch, "target.id"), [Some("e5")]);
}

#[test]
fn a_condition_reads_the_event_at_a_place_of_the_trace() {
    for ocel in (0..30).map(dense) {
        let objects = Query::new(&ocel).objects();
        for n in 0..4 {
            // The objects whose event at this place is like that, if there is one.
            let expected = |is_like_that: &dyn Fn(Event<'_>) -> bool| {
                let is_found = |o: &Object<'_>| o.trace().nth(n).is_some_and(is_like_that);
                sorted(ocel.objects().filter(is_found))
            };
            let is_a = objects.filter(|o| o.trace().nth(n).activity().eq("a"));
            assert_eq!(ids(&is_a), expected(&|e| e.activity().name() == "a"));
            let is_other = objects.filter(|o| !o.trace().nth(n).activity().eq("a"));
            assert_eq!(ids(&is_other), expected(&|e| e.activity().name() != "a"));
            let is_late = objects.filter(|o| o.trace().nth(n).time().gt(at(2)));
            assert_eq!(ids(&is_late), expected(&|e| e.time() > at(2)));
            let is_early = objects.filter(|o| !o.trace().nth(n).time().gt(at(2)));
            assert_eq!(ids(&is_early), expected(&|e| e.time() <= at(2)));
        }
        // Two events of one trace.
        let is_same = objects.filter(|o| {
            let (first, last) = (o.trace().first(), o.trace().last());
            first.activity().eq(last.activity())
        });
        let has_same_ends = |o: &Object<'_>| {
            let ends = o.trace().next().zip(o.trace().last());
            ends.is_some_and(|(first, last)| first.activity().name() == last.activity().name())
        };
        let expected = sorted(ocel.objects().filter(has_same_ends));
        assert_eq!(ids(&is_same), expected);
    }
}

#[test]
fn without_an_event_only_the_comparison_is_unknown() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    let last = |o: &Steps<Tested, ObjectVar>| o.trace().last().activity();
    // "lonely" has no last event, but is no order either.
    let paid = |o: &Steps<Tested, ObjectVar>| (!o.otype().eq("order")).or(last(o).eq("pay"));
    assert_eq!(ids(&objects.filter(paid)), ["i1", "lonely", "o1", "o2"]);
    // Neither true nor false, so it is not true that the condition is false.
    let reminded = |o: &Steps<Tested, ObjectVar>| last(o).eq("remind").or(o.otype().eq("order"));
    assert_eq!(ids(&objects.filter(|o| !reminded(o))), ["i1"]);

    // No text is one of none, not even one that is not there.
    let none = || [""; 0];
    assert_eq!(ids(&objects.filter(|o| last(o).is_in(none()))), [""; 0]);
    assert_eq!(ids(&objects.filter(|o| !last(o).is_in(none()))).len(), 4);

    // An attribute is missing for an event that could have it.
    let amount = |o: &Steps<Tested, ObjectVar>| o.trace().last().value::<i64>("amount");
    assert_eq!(ids(&objects.filter(|o| amount(o).eq(5))), ["i1", "o1"]);
    assert_eq!(ids(&objects.filter(|o| amount(o).is_null())), ["o2"]);
    let is_known = objects.filter(|o| !amount(o).is_null());
    assert_eq!(ids(&is_known), ["i1", "o1"]);
}

#[test]
fn a_rule_reads_the_last_event_that_is_left() {
    let ocel = OCEL::builder()
        .object("c1", "container")
        .object("c2", "container")
        .object("c3", "container")
        .object("t1", "truck")
        .event("e1", "load", at(10))
        .event("e2", "weigh", at(20))
        .event("e3", "depart", at(30))
        .link("e1", "c1", None)
        .link("e2", "c1", None)
        .link("e1", "c2", None)
        .link("e3", "c2", None)
        // Two objects without events.
        .relation("t1", "c1", None)
        .relation("t1", "c3", None)
        .build()
        .unwrap();
    let loaded = |log: &Steps<Left, ObjectVar>| {
        log.filter(|o| {
            let is_loaded = o.trace().last().activity().eq("load");
            (!o.otype().eq("container")).or(is_loaded)
        })
    };
    let filter = Filter::new(&ocel).remove_activities(["weigh"]);
    let kept = filter.keep(|log| loaded(&log.objects()));
    assert_eq!(sorted(kept.collect().unwrap().objects()), ["c1", "t1"]);
    let left = filter.remove(|log| loaded(&log.objects()));
    assert_eq!(sorted(left.collect().unwrap().objects()), ["c2"]);
}

#[test]
fn at_most_one_event_is_still_a_set() {
    let ocel = log();
    let objects = Query::new(&ocel).objects();
    assert_eq!(
        ids(&objects.with(|o| o.trace().nth(2))),
        ids(&objects.filter(|o| o.events().at_least(3)))
    );
    assert_eq!(ids(&objects.without(|o| o.trace().last())), ["lonely"]);
    assert_eq!(
        ids(&objects.filter(|o| o.trace().last().exactly(0))),
        ["lonely"]
    );
    let shared = objects.filter(|o| o.trace().last().objects().at_least(2));
    assert_eq!(ids(&shared), ["i1", "o1"]);
    let confirmed = objects.with(|o| o.trace().first().with_activity("confirm"));
    assert_eq!(ids(&confirmed), ["i1"]);
}

#[test]
fn a_time_can_come_from_an_event_of_another_trace() {
    let ocel = OCEL::builder()
        .object_field("order", "status", DataType::String)
        .object("o1", "order")
        .object("o2", "order")
        .object("o3", "order")
        .object("i1", "item")
        .object_value("o1", "status", at(0), Value::String("open"))
        .object_value("o1", "status", at(20), Value::String("paid"))
        .object_value("o2", "status", at(0), Value::String("open"))
        .object_value("o3", "status", at(0), Value::String("paid"))
        .event("e1", "place", at(10))
        .event("e2", "pay", at(20))
        .event("e3", "check", at(30))
        .link("e1", "o1", None)
        .link("e2", "o1", None)
        .link("e2", "o2", None)
        .link("e1", "i1", None)
        .link("e3", "i1", None)
        .build()
        .unwrap();
    let objects = Query::new(&ocel).objects();
    let status = |o: &Steps<Tested, ObjectVar>| o.value_at("status", o.trace().last().time());
    assert_eq!(ids(&objects.filter(|o| status(o).eq("paid"))), ["o1"]);
    // There is no point in time for o3, and i1 has no such attribute.
    assert_eq!(ids(&objects.filter(|o| !status(o).eq("paid"))), ["o2"]);
    assert_eq!(ids(&objects.filter(|o| status(o).is_null())), [""; 0]);

    // The events of all objects between both ends of a trace.
    let during = |o: &Steps<Tested, ObjectVar>| {
        let (start, end) = (o.trace().first().time(), o.trace().last().time());
        let events = o.events().objects().events();
        events.filter(|e| e.time().gt(start).and(e.time().lt(end)))
    };
    assert_eq!(ids(&objects.with(during)), ["i1"]);
    assert_eq!(ids(&objects.without(during)), ["o1", "o2", "o3"]);

    // From the last event of one trace to the first one after it in another.
    let links = Query::new(&ocel).events().with_id("e1").links();
    let later = links.with(|l| {
        let end = l.object().trace().last().time();
        l.event().objects().traces().after(end).first()
    });
    assert_eq!(ids(&later.objects()), ["o1"]);
    let before_end = objects.filter(|o| {
        let trace = o.trace();
        let before = trace.before(trace.last().time()).last();
        before.activity().eq("place")
    });
    assert_eq!(ids(&before_end), ["i1", "o1"]);
}

#[test]
fn events_at_the_same_time_follow_each_other_as_recorded() {
    let ocel = log();
    let items = Query::new(&ocel).objects().with_otype("item");
    for (source, target, expected) in [("confirm", "pay", 1), ("pay", "confirm", 0)] {
        let directly = items.filter(|o| o.directly_follows(source, target));
        assert_eq!(ids(&directly).len(), expected);
        let eventually = items.filter(|o| o.eventually_follows(source, target));
        assert_eq!(ids(&eventually).len(), expected);
    }
}

#[test]
fn a_removed_event_closes_the_gap_it_leaves() {
    let ocel = log();
    let follows = |ocel: &OCEL| {
        let orders = Query::new(ocel).objects().with_otype("order");
        ids(&orders.filter(|o| o.directly_follows("confirm", "pay")))
    };
    assert_eq!(follows(&ocel), ["o1"]);
    let without = Filter::new(&ocel).remove_activities(["remind"]);
    assert_eq!(follows(&without.collect().unwrap()), ["o1", "o2"]);

    // The next rule sees it as well.
    let kept = without.keep(|log| {
        let objects = log.objects();
        objects.filter(|o| {
            o.directly_follows("confirm", "pay")
                .and(o.trace().nth(2).exists())
        })
    });
    let kept = kept.collect().unwrap();
    assert_eq!(
        kept.objects().map(|o| o.id()).collect::<Vec<_>>(),
        ["o1", "o2"]
    );
    let ends = Filter::new(&ocel)
        .remove(|log| log.objects().traces().last())
        .remove(|log| log.objects().traces().first());
    // The first rule leaves e5 as the only event of the item.
    let ends = ends.collect().unwrap();
    let left: Vec<_> = ends.events().map(|e| e.id()).collect();
    assert_eq!(left, ["e2", "e6"]);
}

#[test]
fn what_does_not_fit_is_an_error() {
    let ocel = log();
    let rule = Filter::new(&ocel).keep(|log| log.objects().traces().pairs());
    let error = rule.collect().unwrap_err();
    assert!(matches!(error, FilterError::Plan(PlanError::Invalid(_))));
    assert!(error.to_string().contains("pairs"), "{error}");

    let objects = Query::new(&ocel).objects();
    let typo = objects.filter(|o| o.directly_follows("confirm", "payy"));
    let error = typo.collect().unwrap_err();
    assert!(matches!(error, QueryError::Plan(PlanError::UnknownActivity(name)) if name == "payy"));
    let typo = objects.traces().filter(|e| e.activity().eq("payy"));
    let error = typo.last().collect().unwrap_err();
    assert!(matches!(error, QueryError::Plan(PlanError::UnknownActivity(name)) if name == "payy"));
    let typo = objects.filter(|o| o.trace().last().activity().eq("payy"));
    let error = typo.collect().unwrap_err();
    assert!(matches!(error, QueryError::Plan(PlanError::UnknownActivity(name)) if name == "payy"));
}

#[test]
fn the_graph_counts_the_pairs_and_both_ends_of_each_trace() {
    let ocel = log();
    let batch = ocel.directly_follows_graph();
    let [place, confirm, pay, remind] = ["place", "confirm", "pay", "remind"].map(Some);
    // The order of the declarations, where "pay" has a field and comes first.
    assert_eq!(
        graph(&batch),
        [
            (("order", None, place), 2),
            (("order", pay, None), 2),
            (("order", place, confirm), 2),
            (("order", confirm, pay), 1),
            (("order", confirm, remind), 1),
            (("order", remind, pay), 1),
            (("item", None, confirm), 1),
            (("item", pay, None), 1),
            (("item", confirm, pay), 1),
        ]
    );
    let is_nullable = |name: &str| batch.schema().field_with_name(name).unwrap().is_nullable();
    let names = ["otype", "source", "target", "count"];
    assert_eq!(names.map(is_nullable), [false, true, true, false]);

    let empty = OCEL::builder().object("o1", "order").build().unwrap();
    let empty = empty.directly_follows_graph();
    assert_eq!((empty.num_rows(), empty.num_columns()), (0, 4));

    for ocel in (0..30).map(dense) {
        let mut expected: BTreeMap<Arrow<'_>, i64> = BTreeMap::new();
        for object in ocel.objects() {
            let events = object.trace().map(|e| Some(e.activity().name()));
            let activities: Vec<_> = events.collect();
            if activities.is_empty() {
                continue;
            }
            let sources = [None].into_iter().chain(activities.iter().copied());
            let targets = activities.iter().copied().chain([None]);
            for (source, target) in sources.zip(targets) {
                let arrow = (object.otype().name(), source, target);
                *expected.entry(arrow).or_default() += 1;
            }
        }
        let batch = ocel.directly_follows_graph();
        let mut found = graph(&batch);
        found.sort_unstable();
        assert_eq!(found, expected.into_iter().collect::<Vec<_>>());
    }
}
