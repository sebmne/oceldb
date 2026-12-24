//! Find the records for which a condition is true.

use std::cmp::Ordering;
use std::ops::{BitAnd, BitOr};

use super::rows::Rows;
use crate::algebra::{E, Interval, Key, Log, Ranks, Relation, Set, Truth};
use crate::engine::path::{Connective, Row};
use crate::engine::plan::{Check, Nearest, Test, TimeBound, Values};
use crate::{Timestamp, Value};

impl<'a> Check<'a> {
    /// The answer for every record of the only kind that it reads.
    pub(super) fn known(&self, log: &'a Log) -> &Truth<Row> {
        let all = || self.ask(&Rows::All(self.table.all(log)), log);
        self.known.get_or_init(all)
    }

    /// The answer for each row.
    pub(super) fn on(&self, rows: &Rows<'_>, log: &'a Log) -> Truth<Row> {
        match (self.depth(), rows) {
            (None, _) => self.ask(rows, log),
            (Some(_), Rows::All(_)) => self.known(log).clone(),
            (Some(depth), _) => {
                let known = self.known(log);
                Truth::of(rows.all(), |row| known.get(rows.record(depth, row)))
            }
        }
    }

    fn ask(&self, rows: &Rows<'_>, log: &'a Log) -> Truth<Row> {
        let all = rows.all();
        match &self.test {
            Test::Constant(answer) => Truth::of(all, |_| Some(*answer)),
            Test::Is(records) => Truth::member(records.clone()),
            Test::Named(find) => find(),
            Test::In(value, others) => Truth::of(all, |row| {
                let value = value.read(log, rows, row)??;
                let mut missing = false;
                for other in others {
                    match other.read(log, rows, row).flatten() {
                        Some(other) if other == value => return Some(true),
                        other => missing |= other.is_none(),
                    }
                }
                (!missing).then_some(false)
            }),
            Test::Compare(left, right, test) => Truth::of(all, |row| {
                let left = left.read(log, rows, row)??;
                let right = right.read(log, rows, row)??;
                // Only a float that is not a number has no order.
                Some(order(left, right).is_some_and(test))
            }),
            Test::IsNull(value) => {
                Truth::of(all, |row| Some(value.read(log, rows, row)?.is_none()))
            }
            Test::Reached(route) => Truth::member(route.ends(log)),
            Test::Single(route, is_single) => {
                let starts = route.starts(log);
                let count = starts.whole().len() as u32;
                let last = route.highest(Ranks::of(&starts, |x| x.pos() + 1), log);
                let first = route.highest(Ranks::of(&starts, |x| count - x.pos()), log);
                let answer = |row| {
                    let (last, first) = last.get(row).zip(first.get(row))?;
                    Some((last - 1 == count - first) == *is_single)
                };
                Truth::member(all.such_that(|row| answer(row) == Some(true)))
            }
            Test::InTime(depth, nearest) => {
                let answer = |row| nearest.is_in_time(rows, row, *depth, log);
                Truth::of(all, |row| Some(answer(row)))
            }
            Test::Count(depth, route, range) => {
                let number = |number| range.contains(&number);
                let owners = route
                    .follow_each(rows, *depth, log)
                    .flat_map(|ends| ends.starts(number).collect::<Vec<_>>());
                Truth::member(Set::of(all, owners))
            }
            Test::Any(depth, attribute, test) => {
                let values = attribute.values(log);
                match test.is_open() {
                    false => values.any(log, test.known(log)).cast(),
                    true => any_of_each(rows, *depth, values, test, log),
                }
            }
            Test::Combine(connective, parts) => {
                let parts = parts.iter().map(|part| part.on(rows, log));
                let all = parts.reduce(match connective {
                    Connective::And => Truth::bitand,
                    Connective::Or => Truth::bitor,
                });
                all.expect("a condition has parts")
            }
            Test::Not(test) => !test.on(rows, log),
        }
    }
}

/// Whether the test is true for any value of the object at this depth, if it
/// also reads other records of the row.
fn any_of_each<'a>(
    rows: &Rows<'_>,
    depth: usize,
    values: &Values,
    test: &Check<'a>,
    log: &'a Log,
) -> Truth<Row> {
    let (mut yes, mut maybe) = (Vec::new(), Vec::new());
    let objects = rows.iter().map(|row| (row, rows.record(depth, row)));
    for block in Relation::blocks(objects) {
        let values = |&(row, object)| values.of(log, object).map(move |value| (row, value));
        let pairs: Vec<_> = block.as_slice().iter().flat_map(values).collect();
        let truth = test.on(&Rows::Reached(&pairs, rows), log);
        let owner = |pair: Key<Row>| pairs[pair.index()].0;
        yes.extend(truth.yes.iter().map(owner));
        maybe.extend((!truth.no).iter().map(owner));
    }
    let is_declared = |row| values.is_declared(rows.record(depth, row));
    Truth {
        yes: Set::of(rows.all(), yes),
        no: rows.all().such_that(is_declared) & &!Set::of(rows.all(), maybe),
    }
}

impl<'a> Nearest<'a> {
    /// Whether the path from the record at this depth leads to an event
    /// within the bound. The last event before it or the first one decides.
    fn is_in_time(&self, rows: &Rows<'_>, row: Key<Row>, depth: usize, log: &'a Log) -> bool {
        // Events are ordered by time, so their position is a rank.
        let count = log.events.len() as u32;
        let is_later = self.bound.is_later;
        let ranks = self.ranks.get_or_init(|| {
            let rank = |event: Key<Row>| match is_later {
                true => event.pos() + 1,
                false => count - event.pos(),
            };
            let events = Ranks::of(&self.events.ends(log), rank);
            self.path.highest(events, log)
        });
        let start = rows.record(depth, row);
        let Some((rank, outer)) = ranks.get(start).zip(self.bound.time(rows, row, log)) else {
            return false;
        };
        let event = if is_later { rank - 1 } else { count - rank };
        self.bound.holds(log.time(Key::at(event)), outer)
    }
}

impl<'a> TimeBound<'a> {
    /// The time to compare with, unless it is missing. The rows are those
    /// around the condition that tests the event.
    fn time(&self, rows: &Rows<'_>, row: Key<Row>, log: &'a Log) -> Option<Timestamp> {
        match self.outer.read(log, rows, row)?? {
            Value::Time(time) => Some(time),
            _ => unreachable!("only times are compared with times"),
        }
    }

    /// Whether an event at a time is on the right side of another time.
    fn holds(&self, event: Timestamp, outer: Timestamp) -> bool {
        let event = event.as_unix_micros().saturating_add(self.shift);
        let outer = outer.as_unix_micros();
        (self.test)(match self.is_later {
            true => outer.cmp(&event),
            false => event.cmp(&outer),
        })
    }
}

/// The events that are within all bounds for a row.
pub(super) fn events_in_time<'a>(
    bounds: &[TimeBound<'a>],
    rows: &Rows<'_>,
    row: Key<Row>,
    log: &'a Log,
) -> Interval<E> {
    let mut events = log.events;
    for bound in bounds {
        let Some(outer) = bound.time(rows, row, log) else {
            return Interval::first(0);
        };
        let holds = |e| bound.holds(log.time(e), outer);
        events = match bound.is_later {
            true => events.cut(|e| !holds(e)).1,
            false => events.cut(holds).0,
        };
    }
    events
}

fn order(left: Value<'_>, right: Value<'_>) -> Option<Ordering> {
    match (left, right) {
        (Value::Time(a), Value::Time(b)) => Some(a.cmp(&b)),
        (Value::Integer(a), Value::Integer(b)) => Some(a.cmp(&b)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(&b),
        _ => unreachable!("Scalar only compares values of one ordered type"),
    }
}
