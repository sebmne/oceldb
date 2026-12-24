//! The operations against their definitions, and a small log on which each
//! result can be checked by hand.

use std::collections::BTreeSet;
use std::path::Path;

use tempfile::TempDir;

use super::*;
use crate::store::Column;
use crate::{DataType, EffectiveTime, OCEL, Timestamp, Value};

enum W {}
enum X {}
enum Y {}

fn positions<S>(set: &Set<S>) -> BTreeSet<u32> {
    set.iter().map(Key::pos).collect()
}

/// All subsets of a set with three elements.
fn subsets<S>() -> impl Iterator<Item = Set<S>> {
    let all = Interval::first(3);
    (0..1 << 3).map(move |bits: u32| all.such_that(|x: Key<S>| bits >> x.pos() & 1 == 1))
}

/// Writes the fibres of a function into a set with three elements.
fn write(f: &Path, values: &[u32], has_members: bool) {
    let fibre = |y| (0u32..).zip(values).filter(move |&(_, &v)| v == y);
    let members: Vec<u32> = (0..3).flat_map(fibre).map(|(x, _)| x).collect();
    let before = |y| values.iter().filter(|&&v| v < y).count() as u32;
    Column::write(f, values).unwrap();
    Column::write(&f.with_extension("offsets"), &[0, 1, 2, 3].map(before)).unwrap();
    if has_members {
        Column::write(&f.with_extension("members"), &members).unwrap();
    }
}

/// All functions from three elements to three.
struct Functions(TempDir);

impl Functions {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn iter(&self) -> impl Iterator<Item = ([u32; 3], Func<X, Y>)> {
        (0..27).map(|code: u32| {
            let values = [code / 9, code / 3 % 3, code % 3];
            let path = self.0.path().join(code.to_string());
            write(&path, &values, true);
            let (x, y) = (Interval::first(3), Interval::first(3));
            (values, Func::open(&path, x, y).unwrap())
        })
    }
}

#[test]
fn image_preimage_and_fibre_match_their_definitions() {
    for (values, f) in Functions::new().iter() {
        let of = |x: u32| values[x as usize];
        for s in subsets::<X>() {
            let expected = positions(&s).into_iter().map(of).collect();
            assert_eq!(positions(&f.image(&s)), expected);
        }
        for t in subsets::<Y>() {
            let expected = (0..3).filter(|&x| t.contains(Key::at(of(x)))).collect();
            assert_eq!(positions(&f.preimage(&t)), expected);
        }
        for y in f.codomain().iter() {
            let expected: Vec<_> = (0..3).filter(|&x| of(x) == y.pos()).collect();
            let fibre = f.fibre(y);
            assert_eq!(fibre.len(), expected.len());
            assert_eq!(fibre.map(Key::pos).collect::<Vec<_>>(), expected);
        }
    }
}

/// Checks a relation with three starts against one set for each start, which
/// follows the same steps. The set operations are tested above.
#[test]
fn a_relation_matches_one_set_for_each_start() {
    fn same<S>(relation: &Relation<W, S>, sets: &[Set<S>; 3]) {
        let pairs = relation.as_slice().iter().map(|(w, x)| (w.pos(), x.pos()));
        let expected = (0..)
            .zip(sets)
            .flat_map(|(w, set)| set.iter().map(move |x| (w, x.pos())));
        assert!(pairs.eq(expected));
        for min in 1..4 {
            let starts: Vec<_> = relation.starts(|n| n >= min).map(Key::pos).collect();
            let large = |&w: &u32| sets[w as usize].iter().count() >= min;
            assert_eq!(starts, (0..3).filter(large).collect::<Vec<_>>());
        }
    }
    let all = Interval::<X>::first(3);
    for (_, f) in Functions::new().iter() {
        let xs = [0, 1, 2].map(|x| Set::of(all, [Key::at(x)]));
        let ys = xs.each_ref().map(|s| f.image(s));
        let back = ys.each_ref().map(|s| f.preimage(s));
        let start = Relation::of((0..3).map(|w| (Key::at(w), Key::at(w))));
        let image = start.image(&f);
        same(&image, &ys);
        same(&image.preimage(&f), &back);
        // An interval for each start, some of them empty.
        for (from, to) in (0..4).flat_map(|from| (0..4).map(move |to| (from, to))) {
            let interval = |w: Key<W>| Interval::new(from.min(w.pos() + 1)..to);
            let inside = |w| all.such_that(|x| interval(Key::at(w)).range().contains(&x.pos()));
            let expected = [0, 1, 2].map(|w| back[w as usize].clone() & &inside(w));
            same(&image.preimage_within(&f, interval), &expected);
        }
        for set in subsets::<X>() {
            let rest = back.each_ref().map(|s| s.clone() & &set);
            let kept = image.preimage(&f).within(&set);
            same(&kept, &rest);
            same(&kept.image(&f), &rest.each_ref().map(|s| f.image(s)));
        }
        for max in 0..4 {
            let all = Relation::<W, X>::of((0..3).map(|w| (Key::at(w), Key::at(w))));
            let all = all.closure(max, |r| r.image(f.cast::<X, X>()));
            let step = |s: Set<X>| f.cast::<X, X>().image(&s);
            same(&all, &xs.each_ref().map(|s| s.clone().closure(max, step)));
        }
    }
}

/// Elements with at least some rank are a set. Following them as ranks and as
/// that set gives the same, whatever the rank is.
#[test]
fn ranks_match_one_set_for_each_rank() {
    fn same<S>(ranks: &Ranks<S>, sets: &[Set<S>; 3]) {
        for (rank, set) in (1u32..).zip(sets) {
            for x in 0..3 {
                let reached = ranks.get(Key::at(x)).is_some_and(|r| r >= rank);
                assert_eq!(reached, set.contains(Key::at(x)));
            }
        }
    }
    let functions = Functions::new();
    let functions: Vec<_> = functions.iter().collect();
    // The ranks 1, 2 and 3 in some order, for all or only some elements.
    for order in [[1, 2, 3], [3, 1, 2], [2, 3, 1]] {
        for kept in subsets::<X>() {
            let rank = |x: Key<X>| order[x.index()];
            let ranks = Ranks::of(&kept, rank);
            let at_least = |r| kept.whole().such_that(|x| kept.contains(x) && rank(x) >= r);
            let sets = [1, 2, 3].map(at_least);
            same(&ranks, &sets);
            for (_, f) in &functions {
                let image = ranks.image(f);
                let images = sets.each_ref().map(|set| f.image(set));
                same(&image, &images);
                let back = images.each_ref().map(|set| f.preimage(set));
                same(&image.preimage(f), &back);
                for max in 0..4 {
                    let step = |x: Ranks<X>| x.image(f.cast());
                    let steps = |x: Set<X>| f.cast().image(&x);
                    let all = Ranks::of(&kept, rank).closure(max, step);
                    same(&all, &[1, 2, 3].map(|r| at_least(r).closure(max, steps)));
                }
            }
            for other in subsets::<X>() {
                let ranks = Ranks::of(&kept, rank).within(&other);
                same(&ranks, &sets.each_ref().map(|set| set.clone() & &other));
            }
        }
    }
}

/// `x ≤ y` implies `f(x) ≤ f(y)`, so the preimage of an interval is one too.
#[test]
fn the_preimage_of_an_interval_under_a_monotone_function() {
    let dir = tempfile::tempdir().unwrap();
    let (x, y) = (Interval::<X>::first(4), Interval::<Y>::first(3));
    for values in [[0, 0, 1, 2], [0, 2, 2, 2], [1, 1, 1, 1]] {
        let path = dir.path().join("f");
        write(&path, &values, false);
        let f = Monotone::open(&path, x, y).unwrap();
        for (from, to) in (0..=3).flat_map(|to| (0..=to).map(move |from| (from, to))) {
            let inside = y.such_that(|y| (from..to).contains(&y.pos()));
            let found = f.interval(Interval::new(from..to));
            let found: BTreeSet<_> = found.iter().map(Key::pos).collect();
            assert_eq!(found, positions(&f.preimage(&inside)));
        }
        for y in y.iter() {
            assert!(f.interval(y).iter().eq(f.fibre(y)));
        }
    }
}

/// Reading `g` along the fibres of `f` and cutting a fibre are only faster.
#[test]
fn a_fibre_with_another_function_and_within_an_interval() {
    let ocel = example();
    let log = &ocel.log;
    for o in log.objects.iter() {
        let links: Vec<_> = log.object.fibre(o).collect();
        let with_events: Vec<_> = links.iter().map(|&l| (l, log.event(l))).collect();
        assert_eq!(
            log.object.fibre(o).with(&log.event).collect::<Vec<_>>(),
            with_events
        );
        for (from, to) in (0..=7).flat_map(|to| (0..=to).map(move |from| (from, to))) {
            let inside = links.iter().filter(|l| (from..to).contains(&l.pos()));
            let interval = Interval::new(from..to);
            assert!(log.object.fibre(o).within(interval).eq(inside.copied()));
        }
        for n in 0..=links.len() {
            assert_eq!(log.object.fibre(o).nth(n), links.get(n).copied());
        }
    }
}

#[test]
fn set_algebra_matches_its_definition_across_word_boundaries() {
    for count in [0, 1, 63, 64, 65, 128, 130] {
        let all = Interval::<X>::first(count);
        let (a, b) = (
            all.such_that(|x| x.pos() % 2 == 0),
            all.such_that(|x| x.pos() % 3 == 0),
        );
        let expected = |test: fn(u32) -> bool| (0..count as u32).filter(|&x| test(x)).collect();
        let cases: [(Set<X>, BTreeSet<u32>); 4] = [
            (a.clone() & &b, expected(|x| x % 6 == 0)),
            (a.clone() | &b, expected(|x| x % 2 == 0 || x % 3 == 0)),
            (!a.clone(), expected(|x| x % 2 == 1)),
            (!!a, expected(|x| x % 2 == 0)),
        ];
        for (set, expected) in cases {
            assert_eq!(positions(&set), expected, "{count} elements");
            assert_eq!(set.is_empty(), expected.is_empty());
        }
    }
}

/// The laws that allow a query to be reordered.
#[test]
fn laws_of_image_and_preimage() {
    for (_, f) in Functions::new().iter() {
        for t in subsets::<Y>() {
            let ft = f.preimage(&t);
            // A filter on the far end can be applied before the step.
            for s in subsets::<X>() {
                let late = f.image(&s) & &t;
                assert_eq!(positions(&late), positions(&f.image(&(s & &ft))));
            }
            for u in subsets::<Y>() {
                let fu = f.preimage(&u);
                let (both, any) = (ft.clone() & &fu, ft.clone() | &fu);
                assert_eq!(positions(&f.preimage(&(t.clone() & &u))), positions(&both));
                assert_eq!(positions(&f.preimage(&(t.clone() | &u))), positions(&any));
            }
            assert_eq!(positions(&f.preimage(&!t)), positions(&!ft));
        }
    }
}

#[test]
fn a_condition_can_be_unknown() {
    let all = Interval::<X>::first(3);
    let truth = |yes, no| {
        Truth::of(all, move |x| match x.pos() {
            pos if pos == yes => Some(true),
            pos if pos == no => Some(false),
            _ => None,
        })
    };
    let answers = |t: Truth<X>| [0, 1, 2].map(|x| t.get(Key::at(x)));
    let (t, f, unknown) = (Some(true), Some(false), None);

    assert_eq!(answers(truth(0, 1)), [t, f, unknown]);
    assert_eq!(answers(!truth(0, 1)), [f, t, unknown]);
    assert_eq!(answers(truth(0, 1) & truth(0, 2)), [t, f, f]);
    assert_eq!(answers(truth(0, 1) | truth(1, 2)), [t, t, unknown]);
}

#[test]
#[should_panic(expected = "sets of different logs")]
fn sets_of_different_logs_do_not_combine() {
    let _ = Interval::<X>::first(1).all() & &Interval::first(2).all();
}

/// Two picks and a shipment. The second pick has five links, two of them
/// identical. A crate contains `i1`, which contains `i2`.
fn example() -> OCEL {
    let time = Timestamp::from_unix_micros;
    let (paid, open) = (Value::String("paid"), Value::String("open"));
    OCEL::builder()
        .event_field("pick", "weight", DataType::Integer)
        .object_field("crate", "status", DataType::String)
        .object_field("item", "status", DataType::String)
        .event("e1", "pick", time(10))
        .event("e2", "pick", time(20))
        .event("e3", "ship", time(30))
        .event_value("e2", "weight", Value::Integer(700))
        .object("i1", "item")
        .object("i2", "item")
        .object("c1", "crate")
        .link("e1", "i1", None)
        .link("e2", "i1", Some("item"))
        .link("e2", "i1", Some("item"))
        .link("e2", "i1", Some("sample"))
        .link("e2", "i2", None)
        .link("e2", "i2", Some(""))
        .link("e3", "i1", Some("item"))
        .relation("i1", "i2", None)
        .relation("c1", "i1", None)
        .object_value("i1", "status", EffectiveTime::Initial, open)
        .object_value("i1", "status", time(10), paid)
        .object_value("i2", "status", time(15), open)
        .build()
        .unwrap()
}

fn event(log: &Log, id: &str) -> Key<E> {
    log.event_id.find(id).unwrap()
}

fn object(log: &Log, id: &str) -> Key<O> {
    log.object_id.find(id).unwrap()
}

fn events<'a>(log: &'a Log, set: &Set<E>) -> Vec<&'a str> {
    set.iter().map(|e| log.event_id(e)).collect()
}

fn objects<'a>(log: &'a Log, set: &Set<O>) -> Vec<&'a str> {
    set.iter().map(|o| log.object_id(o)).collect()
}

fn each<T>(all: Interval<T>) -> Relation<T, T> {
    Relation::of(all.iter().map(|x| (x, x)))
}

#[test]
fn selecting_an_object_is_not_restricting_the_log_to_it() {
    let ocel = example();
    let log = &ocel.log;
    let e2 = event(log, "e2");
    let i1 = Set::of(log.objects, [object(log, "i1")]);

    // `i1` selects `e2`, which keeps its five links.
    let links = log.object.preimage(&i1);
    assert!(log.event.image(&links).contains(e2));
    assert_eq!(log.event.fibre(e2).len(), 5);

    // Only a sublog drops those to other objects.
    let kept = log.event.fibre(e2).filter(|&l| links.contains(l));
    assert_eq!(kept.count(), 3);
    let inside = log.source.preimage(&i1) & &log.target.preimage(&i1);
    assert!(inside.is_empty());
}

#[test]
fn events_and_objects_by_activity_type_and_time() {
    let ocel = example();
    let log = &ocel.log;
    let pick = Set::of(log.activities, log.activity_name.find("pick"));
    let picks = log.activity.preimage(&pick);
    let items = Set::of(log.otypes, log.otype_name.find("item"));

    assert_eq!(events(log, &picks), ["e1", "e2"]);
    assert_eq!(events(log, &!picks), ["e3"]);
    assert_eq!(objects(log, &log.otype.preimage(&items)), ["i1", "i2"]);
    let (before, _) = log
        .events
        .cut(|e| log.time(e) < Timestamp::from_unix_micros(20));
    assert_eq!(before.range(), 0..1);
    assert!(log.activity_name.find("unknown").is_none());
}

#[test]
fn an_initial_value_is_there_before_any_time() {
    let ocel = example();
    let log = &ocel.log;
    let status = |o| log.object_fields.named(log.otype(o), "status").unwrap();
    let read = |id, t| {
        let o = object(log, id);
        log.value_at(o, status(o), Timestamp::from_unix_micros(t))
    };

    assert_eq!(read("i1", 9), Some(Value::String("open")));
    assert_eq!(read("i1", 10), Some(Value::String("paid")));
    assert_eq!(read("i2", 14), None);
    let i1 = object(log, "i1");
    let history = log.history(i1, status(i1)).iter();
    let history: Vec<_> = history.map(|h| (log.for_object(h), log.at(h))).collect();
    let at = EffectiveTime::At(Timestamp::from_unix_micros(10));
    assert_eq!(history, [(i1, EffectiveTime::Initial), (i1, at)]);
}

#[test]
fn events_by_attribute() {
    let ocel = example();
    let log = &ocel.log;
    let weight = |e| log.event_fields.named(log.activity(e), "weight");
    let value = |e| log.event_value(e, weight(e)?);
    let heavy = log
        .events
        .such_that(|e| value(e) == Some(Value::Integer(700)));
    assert_eq!(events(log, &heavy), ["e2"]);
}

/// `objects().filter(|o| o.values("status").any(|v| v.eq("paid")))`
#[test]
fn any_value_of_an_attribute() {
    let ocel = example();
    let log = &ocel.log;
    let item = log.otype_name.find("item").unwrap();
    let status = log.object_fields.named(item, "status").unwrap();

    let values = log.object_field.interval(status).iter();
    let paid = values.filter(|&h| log.object_value(h) == Value::String("paid"));
    let paid = Set::of(log.objects, paid.map(|h| log.for_object(h)));
    assert_eq!(objects(log, &paid), ["i1"]);
}

/// `o.links().filter(|l| l.events().after(e.time() - 10).before(e.time()).exists())`
#[test]
fn links_of_an_object_shortly_before_an_event() {
    let ocel = example();
    let log = &ocel.log;
    let (i1, e3) = (object(log, "i1"), event(log, "e3"));
    let from = Timestamp::from_unix_micros(log.time(e3).as_unix_micros() - 10);

    let (before, _) = log.events.cut(|e| log.time(e) < log.time(e3));
    let (_, shortly_before) = before.cut(|e| log.time(e) < from);
    let links = log.event.interval(shortly_before);
    let links: Vec<_> = log.object.fibre(i1).within(links).map(Key::pos).collect();
    assert_eq!(links, [1, 2, 3]);
}

/// `objects().filter(|o| o.events().with_activity("pick").exactly(1))`
#[test]
fn counting_the_events_of_each_object() {
    let ocel = example();
    let log = &ocel.log;
    let pick = Set::of(log.activities, log.activity_name.find("pick"));
    let events = log.event.image(&log.object.preimage(&each(log.objects)));
    let picks = events.within(&log.activity.preimage(&pick));
    let exactly_one = Set::of(log.objects, picks.starts(|n| n == 1));
    assert_eq!(objects(log, &exactly_one), ["i2"]);
}

/// `events().filter(|e| e.objects().events().after(e.time()).exists())`
#[test]
fn a_later_event_of_the_same_object() {
    let ocel = example();
    let log = &ocel.log;
    let latest = Ranks::of(&log.events.all(), |e| e.pos() + 1);
    let latest = log.object.image(&log.event.preimage(&latest));
    let latest = log.event.image(&log.object.preimage(&latest));

    let has_later = |e| {
        latest
            .get(e)
            .is_some_and(|last| log.time(Key::at(last - 1)) > log.time(e))
    };
    assert_eq!(events(log, &log.events.such_that(has_later)), ["e1", "e2"]);
}

/// Follows a path of relations from any kind of selection.
fn contents<S: Selection<O>>(log: &Log, objects: &S) -> S {
    log.target.image(&log.source.preimage(objects))
}

/// `objects().reachable(3, |o| o.targets())`
#[test]
fn everything_inside_a_crate() {
    let ocel = example();
    let log = &ocel.log;
    let c1 = Set::of(log.objects, [object(log, "c1")]);
    let inside = c1.closure(3, |objects| contents(log, &objects));
    assert_eq!(objects(log, &inside), ["i1", "i2"]);

    // The same path for each start on its own.
    let inside = each(log.objects).closure(3, |objects| contents(log, &objects));
    let with_two = Set::of(log.objects, inside.starts(|n| n == 2));
    assert_eq!(objects(log, &with_two), ["c1"]);
}

/// The first link has no qualifier. It is in neither set, so a condition on
/// a missing value is neither true nor false.
#[test]
fn a_missing_qualifier_matches_neither_a_name_nor_its_negation() {
    let ocel = example();
    let log = &ocel.log;
    let item = log.qualifier_name.find("item").unwrap();
    let is_item = Truth::of(log.links, |l| Some(log.link_qualifier(l)? == item));
    let count = |set: &Set<L>| set.iter().count();
    assert_eq!(
        (count(&is_item.yes), count(&is_item.no), log.links.len()),
        (3, 2, 7)
    );
}
