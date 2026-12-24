//! Decide how to answer a condition.

use std::cell::OnceCell;
use std::cmp::Ordering;
use std::ops::RangeInclusive;
use std::rc::Rc;

use super::attribute::Declarations;
use super::context::{Attribute, Context, Side, Table};
use super::route::Route;
use crate::Value;
use crate::algebra::{Key, Log, Q, Ranks, Set, T, Truth};
use crate::engine::PlanError;
use crate::engine::path::{self, Connective, End, Kind, Operand, Owner, Property, Row, Scope};

/// A condition whose names are resolved, so that it cannot fail anymore.
pub(crate) struct Check<'a> {
    pub(crate) test: Test<'a>,
    /// The records it reads, with one bit for each depth.
    pub(super) reads: u64,
    /// The kind of the first of these records.
    pub(crate) table: Table,
    /// The answer for all records, if it reads only one. It is computed
    /// when it is first needed.
    pub(crate) known: OnceCell<Truth<Row>>,
}

pub(crate) enum Test<'a> {
    Constant(bool),
    /// The record is one of these.
    Is(Set<Row>),
    /// The name of the record is one of those that were asked for.
    Named(Box<dyn Fn() -> Truth<Row> + 'a>),
    In(Side<'a>, Vec<Side<'a>>),
    Compare(Side<'a>, Side<'a>, fn(Ordering) -> bool),
    IsNull(Side<'a>),
    /// The record is at the end of this route. This is a path from the
    /// record to anything, followed from its end.
    Reached(Route<'a>),
    /// Whether only one record leads to this one along the route (`true`), or
    /// several (`false`). This is a path followed from its end as well.
    Single(Route<'a>, bool),
    /// The path from the record at this depth reaches an event in time.
    InTime(usize, Nearest<'a>),
    /// The path from the record at this depth reaches a number of records
    /// in this range, which does not include zero.
    Count(usize, Route<'a>, RangeInclusive<usize>),
    /// The test is true for any value of the object at this depth.
    Any(usize, Rc<Attribute>, Box<Check<'a>>),
    Combine(Connective, Vec<Check<'a>>),
    Not(Box<Check<'a>>),
}

/// The one event that decides whether a path reaches any event in time.
pub(crate) struct Nearest<'a> {
    /// Leads to all events that count, before their time is compared.
    pub(crate) events: Route<'a>,
    /// Leads from these events back to the record.
    pub(crate) path: Route<'a>,
    pub(crate) bound: TimeBound<'a>,
    pub(crate) ranks: OnceCell<Ranks<Row>>,
}

/// A comparison of the time of a tested event with one from further out.
pub(crate) struct TimeBound<'a> {
    pub(crate) outer: Side<'a>,
    /// Whether the event has to be later. If any event is late enough, the
    /// last one is. Otherwise the first one decides.
    pub(crate) is_later: bool,
    /// Added to the time of the event. It does not change their order.
    pub(crate) shift: i64,
    /// Compares the earlier time with the later one.
    pub(crate) test: fn(Ordering) -> bool,
}

impl Check<'_> {
    /// Whether it reads a record further out than the tested one.
    pub(crate) fn is_open(&self) -> bool {
        self.reads > 1
    }

    /// The depth of the record it reads, if it is exactly one. A constant
    /// reads none, so it does not belong to the records of any depth.
    pub(crate) fn depth(&self) -> Option<usize> {
        let depth = || self.reads.trailing_zeros() as usize;
        self.reads.is_power_of_two().then(depth)
    }
}

impl<'a> Context<'a> {
    pub(super) fn check(&self, test: &'a path::Test) -> Result<Check<'a>, PlanError> {
        let (test, reads) = match test {
            path::Test::In(value, others) => self.is_in(value, others)?,
            path::Test::Less(a, b) => self.compare(a, b, Ordering::is_lt)?,
            path::Test::LessOrEqual(a, b) => self.compare(a, b, Ordering::is_le)?,
            path::Test::IsNull(value) => {
                let value = self.side(value)?;
                let reads = value.reads();
                (Test::IsNull(value), reads)
            }
            path::Test::Count(scope, path, min, max) => {
                let route = Route::resolve(path.start, &path.steps, self)?;
                self.count(self.depth(scope)?, route, *min, *max)
            }
            path::Test::Any(owner, field, scope, test) => {
                let depth = self.owner(owner)?;
                let attribute = Rc::new(Attribute {
                    fields: Declarations::find::<T>(field, self.log)?,
                    values: OnceCell::new(),
                });
                let table = Table::Values(attribute.clone());
                let test = self.within(scope, table)?.check(test)?;
                let reads = 1 << depth | test.reads >> 1;
                (Test::Any(depth, attribute, Box::new(test)), reads)
            }
            path::Test::Combine(connective, parts) => {
                let parts = parts.iter().map(|part| self.check(part));
                let parts = parts.collect::<Result<Vec<_>, _>>()?;
                let reads = parts.iter().fold(0, |all, part| all | part.reads);
                (Test::Combine(*connective, parts), reads)
            }
            path::Test::Not(test) => self.not(self.check(test)?),
        };
        Ok(self.new_check(test, reads))
    }

    /// Whether a link or relation with this end is in the part of the log
    /// that a path can use.
    pub(super) fn is_left(&self, end: End) -> Option<Check<'a>> {
        let (kind, set) = match end {
            End::Event | End::Object => (Kind::Link, self.left?.links.clone().cast()),
            End::Source | End::Target => (Kind::Relation, self.left?.relations.clone().cast()),
        };
        Some(Check {
            test: Test::Is(set),
            reads: 1,
            table: kind.into(),
            known: OnceCell::new(),
        })
    }

    fn new_check(&self, test: Test<'a>, reads: u64) -> Check<'a> {
        let first = if reads == 0 {
            0
        } else {
            reads.trailing_zeros()
        };
        Check {
            test,
            reads,
            table: self.table(first as usize).clone(),
            known: OnceCell::new(),
        }
    }

    fn not(&self, check: Check<'a>) -> (Test<'a>, u64) {
        let reads = check.reads;
        (Test::Not(Box::new(check)), reads)
    }

    /// Whether the path from the record at this depth reaches at least `min`
    /// and at most `max` records.
    fn count(&self, depth: usize, route: Route<'a>, min: usize, max: usize) -> (Test<'a>, u64) {
        let start = 1 << depth;
        let route = match (min, max) {
            (0, usize::MAX) => return (Test::Constant(true), 0),
            // Only starts that reach something can be found.
            (0, max) => {
                let (test, reads) = self.count(depth, route, max + 1, usize::MAX);
                return self.not(self.new_check(test, reads));
            }
            (1, usize::MAX) if !route.is_open() => return (Test::Reached(route.reverse()), start),
            // The first and the last record already tell one from several.
            (1, 1) | (2, usize::MAX) if !route.is_open() => {
                return (Test::Single(route.reverse(), max == 1), start);
            }
            (1, usize::MAX) => match route.split_at_time() {
                Ok((path, bound, after)) => {
                    let reads = start | bound.outer.reads();
                    let nearest = Nearest {
                        events: after.reverse(),
                        path: path.reverse(),
                        bound,
                        ranks: OnceCell::new(),
                    };
                    return (Test::InTime(depth, nearest), reads);
                }
                Err(route) => route,
            },
            _ => route,
        };
        let route = route.narrow();
        let reads = start | route.reads();
        (Test::Count(depth, route, min..=max), reads)
    }

    fn compare(
        &self,
        left: &'a Operand,
        right: &'a Operand,
        test: fn(Ordering) -> bool,
    ) -> Result<(Test<'a>, u64), PlanError> {
        let (left, right) = (self.side(left)?, self.side(right)?);
        let reads = left.reads() | right.reads();
        Ok((Test::Compare(left, right, test), reads))
    }

    fn is_in(
        &self,
        value: &'a Operand,
        others: &'a [Operand],
    ) -> Result<(Test<'a>, u64), PlanError> {
        let value = self.side(value)?;
        let others: Result<Vec<_>, _> = others.iter().map(|other| self.side(other)).collect();
        let others = others?;
        if others.is_empty() {
            return Ok((Test::Constant(false), 0));
        }
        let reads = others.iter().fold(value.reads(), |all, o| all | o.reads());
        let names = others.iter().map(|other| match other {
            Side::Value(Value::String(name)) => Some(*name),
            _ => None,
        });
        if let (Side::Property(_, Table::Records(kind), property), Some(names)) =
            (&value, names.collect::<Option<Vec<_>>>())
        {
            return Ok((self.named(*kind, *property, &names)?, reads));
        }
        Ok((Test::In(value, others), reads))
    }

    /// Finds the records whose property is one of the names, without
    /// reading the text of every record.
    fn named(&self, kind: Kind, property: Property, names: &[&str]) -> Result<Test<'a>, PlanError> {
        let log = self.log;
        Ok(match (kind, property) {
            (Kind::Event, Property::Id) => {
                let events = names.iter().filter_map(|id| log.event_id.find(id));
                Test::Is(Set::of(log.events, events).cast())
            }
            (Kind::Object, Property::Id) => {
                let objects = names.iter().filter_map(|id| log.object_id.find(id));
                Test::Is(Set::of(log.objects, objects).cast())
            }
            (Kind::Event, Property::Activity) => {
                let find = |name: &str| log.activity_name.find(name);
                let known = declared(names, find, PlanError::UnknownActivity)?;
                let known = Set::of(log.activities, known);
                let is_known = move |e| Some(known.contains(log.activity(e)));
                Test::Named(Box::new(move || Truth::of(log.events, &is_known).cast()))
            }
            (Kind::Object, Property::OType) => {
                let find = |name: &str| log.otype_name.find(name);
                let known = declared(names, find, PlanError::UnknownOType)?;
                let known = Set::of(log.otypes, known);
                let is_known = move |o| Some(known.contains(log.otype(o)));
                Test::Named(Box::new(move || Truth::of(log.objects, &is_known).cast()))
            }
            (Kind::Link, Property::Qualifier) => {
                let known = qualifiers(log, names);
                let is_known = move |l| Some(known.contains(log.link_qualifier(l)?));
                Test::Named(Box::new(move || Truth::of(log.links, &is_known).cast()))
            }
            (Kind::Relation, Property::Qualifier) => {
                let known = qualifiers(log, names);
                let is_known = move |r| Some(known.contains(log.relation_qualifier(r)?));
                Test::Named(Box::new(move || Truth::of(log.relations, &is_known).cast()))
            }
            _ => unreachable!("a path only reads what its kind of record has"),
        })
    }

    /// Whether a test in a condition inside of these compares the time of the
    /// tested event with one that does not depend on the event.
    pub(super) fn time_bound(&self, scope: &Scope, test: &'a path::Test) -> Option<TimeBound<'a>> {
        let (left, right, test): (_, _, fn(Ordering) -> bool) = match test {
            path::Test::Less(left, right) => (left, right, Ordering::is_lt),
            path::Test::LessOrEqual(left, right) => (left, right, Ordering::is_le),
            _ => return None,
        };
        // By how much the time of the tested event is moved, if this is it.
        let shift = |side: &Operand| {
            let (side, shift) = match side {
                Operand::Shifted(time, shift) => (&**time, *shift),
                time => (time, 0),
            };
            match side {
                Operand::Property(Owner::Tested(s), Property::Time) if s == scope => Some(shift),
                _ => None,
            }
        };
        let (outer, is_later, shift) = match (shift(left), shift(right)) {
            (Some(shift), None) => (right, false, shift),
            (None, Some(shift)) => (left, true, shift),
            _ => return None,
        };
        // This fails if the other side reads the tested event as well.
        let outer = self.side(outer).ok()?;
        Some(TimeBound {
            outer,
            is_later,
            shift,
            test,
        })
    }
}

/// The declarations with these names, or an error for the first unknown one.
fn declared<X>(
    names: &[&str],
    find: impl Fn(&str) -> Option<Key<X>>,
    unknown: fn(String) -> PlanError,
) -> Result<Vec<Key<X>>, PlanError> {
    let find = |&name: &&str| find(name).ok_or_else(|| unknown(name.into()));
    names.iter().map(find).collect()
}

/// The qualifiers with one of these names. An unknown name is no error.
fn qualifiers(log: &Log, names: &[&str]) -> Set<Q> {
    let known = names
        .iter()
        .filter_map(|name| log.qualifier_name.find(name));
    Set::of(log.qualifiers, known)
}
