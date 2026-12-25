//! Traces and what follows directly in them, by handles, queries and filters.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use oceldb::expr::{EventVar, ObjectVar, Steps};
use oceldb::filter::FilterError;
use oceldb::query::Log;
use oceldb::{DataType, Filter, OCEL, Object, PlanError, Query, QueryError, Timestamp, Value};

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
fn queries_find_the_same_as_the_handles() {
    for ocel in (0..30).map(dense) {
        for handle in ocel.objects() {
            let trace: Vec<_> = handle.trace().collect();
            let steps = object(&ocel, handle.id());
            let found = |event: Steps<Log<'_>, EventVar>| ids(&event).pop();
            let expected = |n: Option<usize>| Some(trace.get(n?)?.id().to_owned());

            let traces = steps.trace();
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
    let pairs = object(&ocel, "i1").trace().pairs();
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
    let empty = object(&ocel, "lonely").trace().pairs().collect().unwrap();
    assert_eq!((empty.num_rows(), empty.num_columns()), (0, 8));
}

#[test]
fn a_condition_reads_both_events_of_a_pair() {
    let ocel = log();
    let pairs = Query::new(&ocel).objects().trace().pairs();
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
    let pairs = Query::new(&ocel).objects().trace().pairs();
    // Only the order o2 goes from e5 to e6, although the item takes part in e5.
    let reminded = pairs.filter(|p| p.target().activity().eq("remind"));
    assert_eq!(ids(&reminded.objects()), ["o2"]);
    assert_eq!(ids(&reminded.sources().objects()), ["i1", "o2"]);
    // The query goes on from there.
    assert_eq!(ids(&reminded.objects().trace().first()), ["e3"]);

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
    let pairs = Query::new(&ocel).objects().trace().pairs();
    // The status of the object when the pair ends.
    let paid = pairs.filter(|p| p.object().value_at("status", p.target().time()).eq("paid"));
    assert_eq!(ids(&paid.objects()), ["o1"]);
    // The type of i1 does not declare the attribute, so its answer is unknown.
    let never = pairs.filter(|p| !p.object().values("status").any(|v| v.eq("paid")));
    assert_eq!(ids(&never.objects()), ["o2"]);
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
        .remove(|log| log.objects().trace().last())
        .remove(|log| log.objects().trace().first());
    // The first rule leaves e5 as the only event of the item.
    let ends = ends.collect().unwrap();
    let left: Vec<_> = ends.events().map(|e| e.id()).collect();
    assert_eq!(left, ["e2", "e6"]);
}

#[test]
fn what_does_not_fit_is_an_error() {
    let ocel = log();
    let rule = Filter::new(&ocel).keep(|log| log.objects().trace().pairs());
    let error = rule.collect().unwrap_err();
    assert!(matches!(error, FilterError::Plan(PlanError::Invalid(_))));
    assert!(error.to_string().contains("pairs"), "{error}");

    let objects = Query::new(&ocel).objects();
    let typo = objects.filter(|o| o.directly_follows("confirm", "payy"));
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
