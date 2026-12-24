//! Every path of up to five steps leads to the same records as following
//! the handles of the public API one by one.

use std::collections::HashSet;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use oceldb::path::{EventVar, LinkVar, ObjectVar, RelationVar, Steps};
use oceldb::query::Log;
use oceldb::{Direction, Event, Link, OCEL, Object, Query, Relation, Timestamp};

/// Parallel links and relations, a cycle, a loop, and records without any.
fn log() -> OCEL {
    let at = Timestamp::from_unix_micros;
    OCEL::builder()
        .event("e1", "pay", at(2))
        .event("e2", "ship", at(1))
        .event("alone", "ship", at(3))
        .object("i1", "item")
        .object("o1", "order")
        .object("i2", "item")
        .object("o2", "order")
        .object("lonely", "item")
        .link("e1", "o1", Some("order"))
        .link("e1", "o1", Some("order"))
        .link("e1", "i1", None)
        .link("e2", "o1", Some(""))
        .link("e2", "i2", Some("item"))
        .relation("o1", "i1", Some("has"))
        .relation("o1", "i1", None)
        .relation("i1", "o2", Some("next"))
        .relation("o2", "o1", Some("next"))
        .relation("i2", "i2", Some("same"))
        .build()
        .unwrap()
}

type Row = Vec<Option<String>>;

/// The rows in a fixed order, because a query promises none.
fn rows(batch: &RecordBatch) -> Vec<Row> {
    // The time of an event is covered by query_collect.rs.
    let columns: Vec<_> = batch
        .columns()
        .iter()
        .filter_map(|c| c.as_string_opt::<i64>())
        .collect();
    let row = |row| {
        let cell =
            |c: &&arrow_array::LargeStringArray| c.is_valid(row).then(|| c.value(row).to_owned());
        columns.iter().map(cell).collect()
    };
    sorted((0..batch.num_rows()).map(row))
}

fn sorted(rows: impl Iterator<Item = Row>) -> Vec<Row> {
    let mut rows: Vec<Row> = rows.collect();
    rows.sort();
    rows
}

fn row<const N: usize>(cells: [Option<&str>; N]) -> Row {
    cells.map(|cell| cell.map(str::to_owned)).into()
}

/// Checks a query against the expected records, then all that continue it.
/// Returns the number of queries checked.
trait Check<H> {
    fn check(&self, expected: HashSet<H>, steps: usize) -> usize;
}

type On<'a, S> = Steps<Log<'a>, S>;

fn same<S: std::fmt::Debug>(query: &On<'_, S>, expected: impl Iterator<Item = Row>) {
    assert_eq!(
        rows(&query.collect().unwrap()),
        sorted(expected),
        "{query:?}"
    );
}

impl<'a> Check<Event<'a>> for On<'a, EventVar> {
    fn check(&self, expected: HashSet<Event<'a>>, steps: usize) -> usize {
        let record = |e: &Event| row([Some(e.id()), Some(e.activity().name())]);
        same(self, expected.iter().map(record));
        if steps == 0 {
            return 1;
        }
        let links = expected.iter().flat_map(|e| e.links()).collect();
        1 + self.links().check(links, steps - 1)
    }
}

impl<'a> Check<Object<'a>> for On<'a, ObjectVar> {
    fn check(&self, expected: HashSet<Object<'a>>, steps: usize) -> usize {
        let record = |o: &Object| row([Some(o.id()), Some(o.otype().name())]);
        same(self, expected.iter().map(record));
        if steps == 0 {
            return 1;
        }
        let links = expected.iter().flat_map(|o| o.links()).collect();
        let mut checked = 1 + self.links().check(links, steps - 1);
        for direction in [Direction::Outgoing, Direction::Incoming] {
            let relations = expected.iter().flat_map(|o| o.relations(direction));
            checked += self
                .relations(direction)
                .check(relations.collect(), steps - 1);
        }
        checked
    }
}

impl<'a> Check<Link<'a>> for On<'a, LinkVar> {
    fn check(&self, expected: HashSet<Link<'a>>, steps: usize) -> usize {
        let record = |l: &Link| row([Some(l.event().id()), Some(l.object().id()), l.qualifier()]);
        same(self, expected.iter().map(record));
        if steps == 0 {
            return 1;
        }
        let events = expected.iter().map(|l| l.event()).collect();
        let objects = expected.iter().map(|l| l.object()).collect();
        1 + self.events().check(events, steps - 1) + self.objects().check(objects, steps - 1)
    }
}

impl<'a> Check<Relation<'a>> for On<'a, RelationVar> {
    fn check(&self, expected: HashSet<Relation<'a>>, steps: usize) -> usize {
        let record =
            |r: &Relation| row([Some(r.source().id()), Some(r.target().id()), r.qualifier()]);
        same(self, expected.iter().map(record));
        if steps == 0 {
            return 1;
        }
        let sources = expected.iter().map(|r| r.source()).collect();
        let targets = expected.iter().map(|r| r.target()).collect();
        1 + self.sources().check(sources, steps - 1) + self.targets().check(targets, steps - 1)
    }
}

#[test]
fn every_short_path_leads_to_the_same_records_as_the_handles() {
    let ocel = log();
    let query = Query::new(&ocel);
    let checked = query.events().check(ocel.events().collect(), 5)
        + query.objects().check(ocel.objects().collect(), 5);
    assert_eq!(checked, 178);
}

#[test]
fn shortcuts_skip_the_links_and_relations() {
    let ocel = log();
    let ids = |batch: RecordBatch| -> Vec<String> {
        let rows = rows(&batch).into_iter();
        rows.filter_map(|row| row[0].clone()).collect()
    };
    let query = Query::new(&ocel);
    let (events, objects) = (query.events(), query.objects());

    assert_eq!(ids(events.objects().collect().unwrap()), ["i1", "i2", "o1"]);
    assert_eq!(ids(objects.events().collect().unwrap()), ["e1", "e2"]);
    assert_eq!(
        ids(objects.targets().collect().unwrap()),
        ["i1", "i2", "o1", "o2"]
    );
    assert_eq!(
        ids(objects.sources().collect().unwrap()),
        ["i1", "i2", "o1", "o2"]
    );
}

#[test]
fn a_long_path_does_not_exhaust_the_stack() {
    let ocel = log();
    let mut objects = Query::new(&ocel).objects();
    for _ in 0..4_096 {
        objects = objects.targets();
    }
    // Only the records on a cycle are reached after any number of steps.
    assert_eq!(objects.collect().unwrap().num_rows(), 4);
}
