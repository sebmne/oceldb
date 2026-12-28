//! Reads values and tests conditions for single records.
//!
//! `env` holds the records that a condition can read, from the outermost to
//! the innermost. Every value of a record that is [missing](MISSING) there is
//! undefined.

use std::cmp::Ordering;

use crate::engine::logical::{Comparison, Record, Side};
use crate::engine::physical::{Check, Condition};
use crate::engine::view::View;
use crate::expr::language::{Kind, Property};
use crate::store::{ChangeRow, Row, Rows, Store};
use crate::{Timestamp, Value};

/// Takes the place of a record that a path did not find. No table has a row
/// with this number.
const MISSING: u32 = u32::MAX;

/// The record at a depth, zero for the innermost.
#[inline]
fn at<R: Row>(env: &[u32], depth: usize) -> Option<R> {
    let x = env[env.len() - 1 - depth];
    (x != MISSING).then(|| R::at(x))
}

/// The record that a condition reads.
#[inline]
fn find<R: Row>(record: Record, env: &[u32], view: View<'_>) -> Option<R> {
    let x: u32 = at(env, record.depth)?;
    Some(R::at(record.end.map_or(x, |end| view.ends(end)[x.index()])))
}

/// Reads one side of a comparison. `None` is a missing value, or an attribute
/// that the record cannot have.
pub(in crate::engine) fn read<'v>(
    side: &Side<'v>,
    env: &[u32],
    view: View<'v>,
) -> Option<Value<'v>> {
    let store = view.store;
    match side {
        Side::Value(value) => Some(*value),
        &Side::Tested(depth, _) => {
            let change: ChangeRow = at(env, depth)?;
            Some(store.changed_value(change, store.changes.field.get(change)))
        }
        &Side::Property(record, kind, of) => property(kind, of, find(record, env, view)?, store),
        Side::Event(record, fields) => {
            let event = find(*record, env, view)?;
            store.event_value(event, fields.of(store.events.activity.get(event))?)
        }
        Side::Object(record, fields, at_time) => {
            let object = find(*record, env, view)?;
            let field = fields.of(store.objects.otype.get(object))?;
            store.value_at(object, field, time(at_time, env, view)?)
        }
        Side::Shifted(moved, by) => {
            let micros = time(moved, env, view)?.as_unix_micros();
            Some(Value::Time(Timestamp::from_unix_micros(
                micros.saturating_add(*by),
            )))
        }
    }
}

/// Whether the record can have such a value at all. An activity or object type
/// that does not declare an attribute has no missing value either.
fn can_have(side: &Side<'_>, env: &[u32], view: View<'_>) -> bool {
    let store = view.store;
    match side {
        Side::Value(_) | Side::Tested(..) => true,
        Side::Property(record, ..) => find::<u32>(*record, env, view).is_some(),
        Side::Event(record, fields) => find(*record, env, view)
            .and_then(|event| fields.of(store.events.activity.get(event)))
            .is_some(),
        Side::Object(record, fields, at_time) => {
            let is_declared = find(*record, env, view)
                .and_then(|object| fields.of(store.objects.otype.get(object)))
                .is_some();
            is_declared && time(at_time, env, view).is_some()
        }
        Side::Shifted(time, _) => can_have(time, env, view),
    }
}

/// Reads a side that is a time.
pub(super) fn time(side: &Side<'_>, env: &[u32], view: View<'_>) -> Option<Timestamp> {
    match read(side, env, view)? {
        Value::Time(time) => Some(time),
        _ => unreachable!("only times are compared with times"),
    }
}

fn property(kind: Kind, property: Property, x: u32, store: &Store) -> Option<Value<'_>> {
    let (events, objects) = (&store.events, &store.objects);
    Some(Value::String(match (kind, property) {
        (Kind::Event, Property::Id) => events.id.get(Row::at(x)),
        (Kind::Event, Property::Activity) => store.activities.get(events.activity.get(Row::at(x))),
        (Kind::Event, Property::Time) => return Some(Value::Time(events.time.get(Row::at(x)))),
        (Kind::Object, Property::Id) => objects.id.get(Row::at(x)),
        (Kind::Object, Property::OType) => store.otypes.get(objects.otype.get(Row::at(x))),
        (Kind::Link, Property::Qualifier) => {
            store.qualifiers.get(store.links.qualifier.get(Row::at(x))?)
        }
        (Kind::Relation, Property::Qualifier) => store
            .qualifiers
            .get(store.relations.qualifier.get(Row::at(x))?),
        _ => unreachable!("a path only reads what its kind of record has"),
    }))
}

/// Whether the activity, type or qualifier of a record is one of these.
#[inline]
fn has(kind: Kind, x: u32, codes: &[u32], store: &Store) -> Option<bool> {
    let code = match kind {
        Kind::Event => store.events.activity.get(Row::at(x)).pos(),
        Kind::Object => store.objects.otype.get(Row::at(x)).pos(),
        Kind::Link => store.links.qualifier.get(Row::at(x))?.pos(),
        Kind::Relation => store.relations.qualifier.get(Row::at(x))?.pos(),
        Kind::Pair => unreachable!("a pair is a link"),
    };
    Some(codes.contains(&code))
}

impl<'a> Condition<'a> {
    /// Whether it is true for this record, after those in `env`.
    #[inline]
    pub(super) fn on(&self, x: u32, env: &mut Vec<u32>, view: View<'a>) -> bool {
        // By far the most common condition needs no list of records.
        if let Check::Compare(Comparison::Has(0, kind, codes), wanted) = &self.check {
            return has(*kind, x, codes, view.store) == Some(*wanted);
        }
        env.push(x);
        let answer = self.holds(env, view);
        env.pop();
        answer
    }

    fn holds(&self, env: &mut Vec<u32>, view: View<'a>) -> bool {
        let store = view.store;
        match &self.check {
            // An unknown answer is not the one that is asked for.
            Check::Compare(comparison, wanted) => comparison.answer(env, view) == Some(*wanted),
            Check::Any(record, fields, test, wanted) => {
                let Some(object) = find(*record, env, view) else {
                    return false;
                };
                let Some(field) = fields.of(store.objects.otype.get(object)) else {
                    return false;
                };
                let mut changes = Rows::from(store.history(object, field));
                match wanted {
                    true => changes.any(|change| test.on(change.pos(), env, view)),
                    false => changes.all(|change| test.on(change.pos(), env, view)),
                }
            }
            Check::Match(test) => test.holds(env, view),
            Check::With(depth, route, test) => {
                let found = at(env, *depth).and_then(|x| route.only(x, env, view));
                env.push(found.unwrap_or(MISSING));
                let answer = test.holds(env, view);
                env.pop();
                answer
            }
            Check::All(parts) => parts.iter().all(|part| part.holds(env, view)),
            Check::Either(parts) => parts.iter().any(|part| part.holds(env, view)),
        }
    }
}

impl Comparison<'_> {
    /// `None` if a missing value makes the answer unknown.
    fn answer(&self, env: &[u32], view: View<'_>) -> Option<bool> {
        let store = view.store;
        Some(match self {
            Self::Always(answer) => *answer,
            Self::Is(depth, ids) => ids.binary_search(&at(env, *depth)?).is_ok(),
            Self::Has(depth, kind, codes) => has(*kind, at(env, *depth)?, codes, store)?,
            Self::In(value, constants, others) => {
                let value = read(value, env, view)?;
                if constants.contains(value) {
                    return Some(true);
                }
                let mut is_unknown = false;
                for other in others {
                    match read(other, env, view) {
                        Some(other) if other == value => return Some(true),
                        Some(_) => {}
                        None => is_unknown = true,
                    }
                }
                return (!is_unknown).then_some(false);
            }
            Self::Less(a, b) => {
                compare(read(a, env, view)?, read(b, env, view)?).is_some_and(Ordering::is_lt)
            }
            Self::LessOrEqual(a, b) => {
                compare(read(a, env, view)?, read(b, env, view)?).is_some_and(Ordering::is_le)
            }
            Self::IsNull(value) => {
                can_have(value, env, view).then(|| read(value, env, view).is_none())?
            }
        })
    }
}

/// The order of two values, unless one of them is not a number.
fn compare(a: Value<'_>, b: Value<'_>) -> Option<Ordering> {
    match (a, b) {
        (Value::Time(a), Value::Time(b)) => Some(a.cmp(&b)),
        (Value::Integer(a), Value::Integer(b)) => Some(a.cmp(&b)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(&b),
        _ => unreachable!("only values of one ordered type are compared"),
    }
}
