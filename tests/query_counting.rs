//! Counting the end of every path of up to three steps for each start,
//! against following the handles of the public API.

use std::cell::Cell;
use std::collections::HashSet;

use arrow_array::cast::AsArray;
use oceldb::expr::{Condition, EventVar, LinkVar, ObjectVar, RelationVar, Scope, Steps, Tested};
use oceldb::query::Log;
use oceldb::{
    Direction, Event, Link, OCEL, Object, PlanError, Query, QueryError, Relation, Timestamp,
};

/// Copies of a small log with parallel links and relations and a cycle.
/// Together they are more records than are counted at once.
const COPIES: usize = 300;

fn log() -> OCEL {
    let mut log = OCEL::builder();
    for i in 0..COPIES {
        let id = |name: &str| format!("{name}-{i}");
        // Some copies lack a few links, so that neighbours differ.
        let time = Timestamp::from_unix_micros(i as i64);
        for (event, activity) in [("e1", "pay"), ("e2", "ship"), ("e3", "ship"), ("e4", "pay")] {
            log = log.event(&id(event), activity, time);
        }
        for (object, otype) in [
            ("o1", "order"),
            ("o2", "order"),
            ("i1", "item"),
            ("i2", "item"),
        ] {
            log = log.object(&id(object), otype);
        }
        let links = [
            ("e1", "o1", Some("a")),
            ("e1", "o1", Some("a")),
            ("e1", "i1", None),
            ("e2", "o1", Some("b")),
            ("e2", "o2", Some("a")),
            ("e3", "i1", Some("b")),
            ("e3", "o1", None),
        ];
        for (event, object, qualifier) in links.into_iter().skip(i % 3) {
            log = log.link(&id(event), &id(object), qualifier);
        }
        let relations = [
            ("o1", "i1", Some("a")),
            ("o1", "i1", None),
            ("o1", "o2", Some("a")),
            ("o2", "o1", Some("b")),
            ("i1", "i1", Some("a")),
        ];
        for (source, target, qualifier) in relations.into_iter().skip(i % 2) {
            log = log.relation(&id(source), &id(target), qualifier);
        }
    }
    log.build().unwrap()
}

const STEPS: usize = 3;
/// The most different steps that one kind of record offers.
const CHOICES: usize = 5;

/// The step with this number, or none if this kind has fewer steps.
trait Walk: Sized {
    type Records;
    /// Follows the steps and asks for the number of records at the end.
    fn walk(&self, steps: &[usize], count: &dyn Count) -> Option<Condition>;
    /// Follows the same steps with the handles.
    fn handles(records: Self::Records, steps: &[usize]) -> usize;
}

/// The first step, which starts at the record under test.
trait Start {
    fn start(&self, steps: &[usize], count: &dyn Count) -> Option<Condition>;
    /// Any condition at all.
    fn condition(&self) -> Condition;
}

impl Start for Steps<Tested, EventVar> {
    fn start(&self, steps: &[usize], count: &dyn Count) -> Option<Condition> {
        let (step, rest) = steps.split_first()?;
        match step {
            0 => self.links().walk(rest, count),
            1 => self.with_activity("ship").walk(rest, count),
            _ => None,
        }
    }

    fn condition(&self) -> Condition {
        self.id().eq("")
    }
}

impl Start for Steps<Tested, ObjectVar> {
    fn start(&self, steps: &[usize], count: &dyn Count) -> Option<Condition> {
        let (step, rest) = steps.split_first()?;
        match step {
            0 => self.links().walk(rest, count),
            1 => self.relations(Direction::Outgoing).walk(rest, count),
            2 => self.relations(Direction::Incoming).walk(rest, count),
            3 => self.with_otype("order").walk(rest, count),
            4 => self.reachable(2, |o| o.targets()).walk(rest, count),
            _ => None,
        }
    }

    fn condition(&self) -> Condition {
        self.id().eq("")
    }
}

trait Count {
    fn events(&self, end: &Steps<Scope, EventVar>) -> Condition;
    fn objects(&self, end: &Steps<Scope, ObjectVar>) -> Condition;
    fn links(&self, end: &Steps<Scope, LinkVar>) -> Condition;
    fn relations(&self, end: &Steps<Scope, RelationVar>) -> Condition;
}

/// Expands to every kind, because `Count` cannot be generic.
macro_rules! count {
    ($name:ident, $condition:expr) => {
        struct $name(usize);
        impl Count for $name {
            fn events(&self, end: &Steps<Scope, EventVar>) -> Condition {
                $condition(end, self.0)
            }
            fn objects(&self, end: &Steps<Scope, ObjectVar>) -> Condition {
                $condition(end, self.0)
            }
            fn links(&self, end: &Steps<Scope, LinkVar>) -> Condition {
                $condition(end, self.0)
            }
            fn relations(&self, end: &Steps<Scope, RelationVar>) -> Condition {
                $condition(end, self.0)
            }
        }
    };
}
count!(AtLeast, Steps::at_least);
count!(AtMost, Steps::at_most);
count!(Exactly, Steps::exactly);

type Of<S> = Steps<Scope, S>;

impl Walk for Of<EventVar> {
    type Records = HashSet<Event<'static>>;

    fn walk(&self, steps: &[usize], count: &dyn Count) -> Option<Condition> {
        let Some((step, rest)) = steps.split_first() else {
            return Some(count.events(self));
        };
        match step {
            0 => self.links().walk(rest, count),
            1 => self.with_activity("ship").walk(rest, count),
            _ => None,
        }
    }

    fn handles(records: Self::Records, steps: &[usize]) -> usize {
        let Some((step, rest)) = steps.split_first() else {
            return records.len();
        };
        let records = records.into_iter();
        match step {
            0 => Of::<LinkVar>::handles(records.flat_map(|e| e.links()).collect(), rest),
            _ => Self::handles(
                records.filter(|e| e.activity().name() == "ship").collect(),
                rest,
            ),
        }
    }
}

impl Walk for Of<ObjectVar> {
    type Records = HashSet<Object<'static>>;

    fn walk(&self, steps: &[usize], count: &dyn Count) -> Option<Condition> {
        let Some((step, rest)) = steps.split_first() else {
            return Some(count.objects(self));
        };
        match step {
            0 => self.links().walk(rest, count),
            1 => self.relations(Direction::Outgoing).walk(rest, count),
            2 => self.relations(Direction::Incoming).walk(rest, count),
            3 => self.with_otype("order").walk(rest, count),
            4 => self.reachable(2, |o| o.targets()).walk(rest, count),
            _ => None,
        }
    }

    fn handles(records: Self::Records, steps: &[usize]) -> usize {
        let Some((step, rest)) = steps.split_first() else {
            return records.len();
        };
        let targets = |of: &Self::Records| -> Self::Records {
            let relations = of.iter().flat_map(|o| o.relations(Direction::Outgoing));
            relations.map(|r| r.target()).collect()
        };
        match step {
            0 => Of::<LinkVar>::handles(records.iter().flat_map(|o| o.links()).collect(), rest),
            1 | 2 => {
                let direction = [Direction::Outgoing, Direction::Incoming][step - 1];
                let relations = records.iter().flat_map(|o| o.relations(direction));
                Of::<RelationVar>::handles(relations.collect(), rest)
            }
            3 => {
                let orders = records.into_iter().filter(|o| o.otype().name() == "order");
                Self::handles(orders.collect(), rest)
            }
            _ => {
                let once = targets(&records);
                let twice = targets(&once);
                Self::handles(&once | &twice, rest)
            }
        }
    }
}

impl Walk for Of<LinkVar> {
    type Records = HashSet<Link<'static>>;

    fn walk(&self, steps: &[usize], count: &dyn Count) -> Option<Condition> {
        let Some((step, rest)) = steps.split_first() else {
            return Some(count.links(self));
        };
        match step {
            0 => self.events().walk(rest, count),
            1 => self.objects().walk(rest, count),
            2 => self.filter(|l| l.qualifier().eq("a")).walk(rest, count),
            _ => None,
        }
    }

    fn handles(records: Self::Records, steps: &[usize]) -> usize {
        let Some((step, rest)) = steps.split_first() else {
            return records.len();
        };
        let records = records.into_iter();
        match step {
            0 => Of::<EventVar>::handles(records.map(|l| l.event()).collect(), rest),
            1 => Of::<ObjectVar>::handles(records.map(|l| l.object()).collect(), rest),
            _ => Self::handles(
                records.filter(|l| l.qualifier() == Some("a")).collect(),
                rest,
            ),
        }
    }
}

impl Walk for Of<RelationVar> {
    type Records = HashSet<Relation<'static>>;

    fn walk(&self, steps: &[usize], count: &dyn Count) -> Option<Condition> {
        let Some((step, rest)) = steps.split_first() else {
            return Some(count.relations(self));
        };
        match step {
            0 => self.sources().walk(rest, count),
            1 => self.targets().walk(rest, count),
            2 => self.filter(|r| r.qualifier().eq("a")).walk(rest, count),
            _ => None,
        }
    }

    fn handles(records: Self::Records, steps: &[usize]) -> usize {
        let Some((step, rest)) = steps.split_first() else {
            return records.len();
        };
        let records = records.into_iter();
        match step {
            0 => Of::<ObjectVar>::handles(records.map(|r| r.source()).collect(), rest),
            1 => Of::<ObjectVar>::handles(records.map(|r| r.target()).collect(), rest),
            _ => Self::handles(
                records.filter(|r| r.qualifier() == Some("a")).collect(),
                rest,
            ),
        }
    }
}

/// Every list of up to `STEPS` numbers below `CHOICES`.
fn paths() -> Vec<Vec<usize>> {
    let mut paths = vec![vec![]];
    let mut from = 0;
    for _ in 0..STEPS {
        let to = paths.len();
        for i in from..to {
            for step in 0..CHOICES {
                let mut path = paths[i].clone();
                path.push(step);
                paths.push(path);
            }
        }
        from = to;
    }
    paths
}

fn ids<S>(found: &Steps<Log<'_>, S>) -> HashSet<String> {
    let batch = found.collect().unwrap();
    let ids = batch.column(0).as_string::<i64>();
    ids.iter().map(|id| id.unwrap().to_owned()).collect()
}

/// Checks all paths from one kind of record. Returns how many there are.
fn check<S>(
    all: &Steps<Log<'static>, S>,
    numbers: impl Fn(&[usize]) -> Vec<(&'static str, usize)>,
) -> usize
where
    Steps<Tested, S>: Start,
{
    let mut checked = 0;
    for path in paths() {
        let exists = Cell::new(true);
        let filtered = |count: &dyn Count| {
            all.filter(|x| {
                let condition = x.start(&path, count);
                exists.set(condition.is_some());
                condition.unwrap_or_else(|| x.condition())
            })
        };
        // Building alone shows whether the path exists.
        let _ = filtered(&AtLeast(1));
        if !exists.get() {
            continue;
        }
        checked += 1;
        let numbers = numbers(&path);
        for n in 0..5 {
            let expected = |test: &dyn Fn(usize) -> bool| -> HashSet<String> {
                let passing = numbers.iter().filter(|&&(_, number)| test(number));
                passing.map(|&(id, _)| id.to_owned()).collect()
            };
            let least = ids(&filtered(&AtLeast(n)));
            assert_eq!(least, expected(&|k| k >= n), "{path:?} at least {n}");
            let most = ids(&filtered(&AtMost(n)));
            assert_eq!(most, expected(&|k| k <= n), "{path:?} at most {n}");
            let exactly = ids(&filtered(&Exactly(n)));
            assert_eq!(exactly, expected(&|k| k == n), "{path:?} exactly {n}");
        }
    }
    checked
}

#[test]
fn every_short_path_counts_the_same_records_as_the_handles() {
    // Leaked, so that the handles fit an associated type.
    let ocel: &'static OCEL = Box::leak(Box::new(log()));
    let query = Query::new(ocel);

    let events = check(&query.events(), |path| {
        let number = |e: Event<'static>| (e.id(), Of::<EventVar>::handles([e].into(), path));
        ocel.events().map(number).collect()
    });
    let objects = check(&query.objects(), |path| {
        let number = |o: Object<'static>| (o.id(), Of::<ObjectVar>::handles([o].into(), path));
        ocel.objects().map(number).collect()
    });
    assert_eq!((events, objects), (22, 98));
}

#[test]
fn the_largest_numbers_are_allowed() {
    let ocel = log();
    let events = Query::new(&ocel).events();
    let all = 4 * COPIES;
    let count = |test: fn(&Steps<Tested, EventVar>) -> Condition| events.filter(test).collect();
    assert_eq!(
        count(|e| e.links().at_least(usize::MAX))
            .unwrap()
            .num_rows(),
        0
    );
    assert_eq!(
        count(|e| e.links().exactly(usize::MAX)).unwrap().num_rows(),
        0
    );
    assert_eq!(
        count(|e| e.links().at_most(usize::MAX)).unwrap().num_rows(),
        all
    );
    let typo = count(|e| e.objects().with_otype("typo").at_most(usize::MAX));
    assert!(matches!(
        typo,
        Err(QueryError::Plan(PlanError::UnknownOType(_)))
    ));
}

/// Every event shares its object with all others. To look at all of them for
/// each event would take minutes.
#[test]
fn counting_stops_when_the_answer_is_certain() {
    const N: usize = 100_000;
    let mut log = OCEL::builder().object("hub", "x");
    for i in 0..N {
        let id = format!("e{i}");
        log = log.event(&id, "a", Timestamp::from_unix_micros(i as i64));
        log = log.link(&id, "hub", None);
    }
    let ocel = log.build().unwrap();
    let events = Query::new(&ocel).events();
    let count = |found: Steps<Log<'_>, EventVar>| found.collect().unwrap().num_rows();

    assert_eq!(
        count(events.filter(|e| e.objects().events().at_least(2))),
        N
    );
    assert_eq!(count(events.filter(|e| e.objects().events().at_most(5))), 0);
    assert_eq!(count(events.filter(|e| e.objects().events().exactly(3))), 0);
    // The object is reached again from every event.
    let again = events.filter(|e| e.objects().events().objects().events().at_least(4));
    assert_eq!(count(again), N);
    // Inside another condition, each event is tested on its own.
    let either = events.filter(|e| {
        let is_last = e.id().eq(format!("e{}", N - 1));
        is_last.or(e.objects().events().at_most(5))
    });
    assert_eq!(count(either), 1);
}
