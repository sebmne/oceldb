//! Answers a path in the simplest way there is.
//!
//! It follows the definitions word by word, reads every link for every step
//! and shares no decision with the engine.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use crate::engine::view::View;
use crate::expr::language::{
    Connective, End, Kind, Literal, Operand, Owner, Path, Place, Property, Step, Test, Turn,
};
use crate::store::{EventRow, ObjectRow, Row, Rows};
use crate::{Timestamp, Value};

/// The records that can be read, and what they are called.
type Known = Vec<(Owner, Kind, u32)>;

/// The bound records of each row, followed by the one at its end.
pub(super) fn rows(path: &Path, view: View<'_>) -> Vec<Vec<u32>> {
    let starts = view.all(path.start).to_vec();
    let mut rows: BTreeSet<(Vec<u32>, u32)> = starts.into_iter().map(|x| (vec![], x)).collect();
    let mut kind = path.start;
    let (mut names, mut is_bound) = (Vec::new(), false);
    for step in &path.steps {
        if let Step::Bind(bound) = step {
            names.push(Owner::Bound(bound.name.clone(), kind));
            let bind = |(mut bound, x): (Vec<_>, _)| {
                bound.push(x);
                (bound, x)
            };
            rows = rows.into_iter().map(bind).collect();
            is_bound = true;
            continue;
        }
        let mut next = BTreeSet::new();
        for (bound, x) in rows {
            let known = names.iter().zip(&bound);
            let known: Known = known
                .map(|(name, &x)| (name.clone(), of(name), x))
                .collect();
            let ends = after(step, kind, x, &known, view);
            next.extend(ends.into_iter().map(|y| (bound.clone(), y)));
        }
        rows = next;
        if let Some(end) = step.end() {
            (kind, is_bound) = (end, false);
        }
    }
    // The last record is not repeated if it has a name.
    let row = |(mut bound, x): (Vec<_>, _)| {
        bound.extend((!is_bound).then_some(x));
        bound
    };
    rows.into_iter().map(row).collect()
}

fn of(owner: &Owner) -> Kind {
    match owner {
        Owner::Bound(_, kind) => *kind,
        _ => unreachable!("only bound records have a name"),
    }
}

/// The records that a path leads to from one record.
fn ends(path: &Path, x: u32, known: &Known, view: View<'_>) -> BTreeSet<u32> {
    let mut kind = path.start;
    path.steps.iter().fold(BTreeSet::from([x]), |found, step| {
        let next = found
            .into_iter()
            .flat_map(|x| after(step, kind, x, known, view))
            .collect();
        kind = step.end().unwrap_or(kind);
        next
    })
}

/// The records that one step leads to from one record.
fn after(step: &Step, kind: Kind, x: u32, known: &Known, view: View<'_>) -> BTreeSet<u32> {
    match step {
        Step::Preimage(end) => {
            let is_left = |l: &u32| view.left(*end).is_none_or(|left| left.contains(*l));
            let edges = (0u32..).zip(view.ends(*end)).filter(|&(_, &y)| y == x);
            edges.map(|(l, _)| l).filter(is_left).collect()
        }
        Step::Image(end) => BTreeSet::from([view.ends(*end)[x as usize]]),
        Step::Nth(n) => links_by_event(x, view)
            .keys()
            .nth(*n)
            .copied()
            .into_iter()
            .collect(),
        Step::Pairs => {
            let links = links_by_event(x, view);
            let sources = links.values().take(links.len().saturating_sub(1));
            sources.map(|links| links[0]).collect()
        }
        Step::At(place) => BTreeSet::from([record_at(*place, x, view)]),
        Step::Turn(turn) => {
            let event = view.ends(End::Event)[x as usize];
            let links = links_by_event(view.ends(End::Object)[x as usize], view);
            let mut before: Vec<_> = links.range(..event).map(|(_, links)| links).collect();
            let mut after = links.range(event + 1..).map(|(_, links)| links);
            let events: Vec<_> = match turn {
                Turn::Next => after.next().into_iter().collect(),
                Turn::Previous => before.pop().into_iter().collect(),
                Turn::Later => after.collect(),
                Turn::Earlier => before,
            };
            events.into_iter().flatten().copied().collect()
        }
        Step::Keep(scope, test) => {
            let mut known = known.clone();
            known.push((Owner::Tested(scope.clone()), kind, x));
            let is_kept = answer(test, &known, view) == Some(true);
            is_kept.then_some(x).into_iter().collect()
        }
        Step::Repeat(repeat) => {
            let (mut found, mut level) = (BTreeSet::new(), BTreeSet::from([x]));
            // No shortest way is longer than the number of objects.
            for _ in 0..repeat.max_depth.min(view.count(Kind::Object)) {
                let mut next = BTreeSet::new();
                for x in level {
                    let mut known = known.clone();
                    known.push((Owner::Tested(repeat.start.clone()), Kind::Object, x));
                    next.extend(ends(&repeat.path, x, &known, view));
                }
                level = &next - &found;
                found.extend(next);
            }
            found
        }
        Step::Bind(_) => unreachable!("only a whole path binds records"),
    }
}

/// The trace of an object, with its links at each event.
fn links_by_event(object: u32, view: View<'_>) -> BTreeMap<u32, Vec<u32>> {
    let mut links: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let ends = view.ends(End::Event).iter().zip(view.ends(End::Object));
    for (link, (&event, &o)) in (0..).zip(ends) {
        if o == object && view.left(End::Event).is_none_or(|left| left.contains(link)) {
            links.entry(event).or_default().push(link);
        }
    }
    links
}

/// A record of the pair that a link stands for.
fn record_at(place: Place, link: u32, view: View<'_>) -> u32 {
    let event = view.ends(End::Event)[link as usize];
    let object = view.ends(End::Object)[link as usize];
    let links = links_by_event(object, view);
    match place {
        Place::Object => object,
        Place::Source => event,
        Place::Target => *links.range(event + 1..).next().expect("a next event").0,
    }
}

/// `None` if the answer is unknown.
fn answer<'v>(test: &'v Test, known: &Known, view: View<'v>) -> Option<bool> {
    let value = |of: &'v Operand| read(of, known, view);
    let order = |a: &'v Operand, b: &'v Operand| -> Option<Ordering> {
        Some(match (value(a)?, value(b)?) {
            (Value::Time(a), Value::Time(b)) => a.cmp(&b),
            (Value::Integer(a), Value::Integer(b)) => a.cmp(&b),
            _ => unreachable!("random paths only compare times or integers"),
        })
    };
    match test {
        Test::In(_, others) if others.is_empty() => Some(false),
        Test::In(a, others) => {
            let a = value(a)?;
            any(others.iter().map(|b| Some(value(b)? == a)))
        }
        Test::Less(a, b) => Some(order(a, b)?.is_lt()),
        Test::LessOrEqual(a, b) => Some(order(a, b)?.is_le()),
        Test::IsNull(of) => can_have(of, known, view).then(|| value(of).is_none()),
        Test::Count(scope, path, min, max) => {
            let (_, x) = find(&Owner::Tested(scope.clone()), known, view);
            let count = ends(path, x, known, view).len();
            Some((*min..=*max).contains(&count))
        }
        Test::Any(owner, field, scope, test) => {
            let store = view.store;
            let object = ObjectRow::at(find(owner, known, view).1);
            let field = store
                .object_fields
                .find(store.objects.otype.get(object), &field.name)?;
            any(Rows::from(store.history(object, field)).map(|change| {
                let mut known = known.clone();
                known.push((Owner::Tested(scope.clone()), Kind::Object, change.pos()));
                answer(test, &known, view)
            }))
        }
        Test::Combine(Connective::Or, parts) => any(parts.iter().map(|p| answer(p, known, view))),
        Test::Combine(Connective::And, parts) => {
            any(parts.iter().map(|p| Some(!answer(p, known, view)?))).map(|is_any| !is_any)
        }
        Test::Not(test) => Some(!answer(test, known, view)?),
    }
}

/// Whether any answer is yes. Without one, an unknown answer decides.
fn any(answers: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    let answers: Vec<_> = answers.collect();
    match answers.contains(&Some(true)) {
        true => Some(true),
        false => (!answers.contains(&None)).then_some(false),
    }
}

fn find(owner: &Owner, known: &Known, view: View<'_>) -> (Kind, u32) {
    if let Owner::At(scope, place) = owner {
        let (_, link) = find(&Owner::Tested(scope.clone()), known, view);
        return (place.kind(), record_at(*place, link, view));
    }
    if let Owner::End(scope, end) = owner {
        let (_, x) = find(&Owner::Tested(scope.clone()), known, view);
        return (end.kind(), view.ends(*end)[x as usize]);
    }
    let is_it = |other: &Owner| match (owner, other) {
        (Owner::Tested(a), Owner::Tested(b)) => a == b,
        (Owner::Bound(a, _), Owner::Bound(b, _)) => a == b,
        _ => false,
    };
    let found = known.iter().find(|(other, ..)| is_it(other));
    found
        .map(|&(_, kind, x)| (kind, x))
        .expect("a known record")
}

fn time(of: &Operand, known: &Known, view: View<'_>) -> Timestamp {
    match read(of, known, view) {
        Some(Value::Time(time)) => time,
        _ => unreachable!("every event has a time"),
    }
}

/// Whether the type of the record declares the attribute.
fn can_have(of: &Operand, known: &Known, view: View<'_>) -> bool {
    let store = view.store;
    match of {
        Operand::Value(owner, field) => {
            let activity = store
                .events
                .activity
                .get(EventRow::at(find(owner, known, view).1));
            store.event_fields.find(activity, &field.name).is_some()
        }
        Operand::ValueAt(owner, field, _) => {
            let otype = store
                .objects
                .otype
                .get(ObjectRow::at(find(owner, known, view).1));
            store.object_fields.find(otype, &field.name).is_some()
        }
        _ => true,
    }
}

fn read<'v>(of: &'v Operand, known: &Known, view: View<'v>) -> Option<Value<'v>> {
    let store = view.store;
    let (events, objects) = (&store.events, &store.objects);
    match of {
        Operand::Literal(Literal::Integer(value)) => Some(Value::Integer(*value)),
        Operand::Literal(Literal::Float(value)) => Some(Value::Float(*value)),
        Operand::Literal(Literal::Boolean(value)) => Some(Value::Boolean(*value)),
        Operand::Literal(Literal::String(value)) => Some(Value::String(value)),
        Operand::Literal(Literal::Time(value)) => Some(Value::Time(*value)),
        Operand::Shifted(moved, by) => {
            let moved = time(moved, known, view).as_unix_micros();
            Some(Value::Time(Timestamp::from_unix_micros(moved + by)))
        }
        Operand::Value(owner, field) => {
            let event = EventRow::at(find(owner, known, view).1);
            let field = store
                .event_fields
                .find(events.activity.get(event), &field.name)?;
            store.event_value(event, field)
        }
        Operand::ValueAt(owner, field, at) => {
            let object = ObjectRow::at(find(owner, known, view).1);
            let field = store
                .object_fields
                .find(objects.otype.get(object), &field.name)?;
            store.value_at(object, field, time(at, known, view))
        }
        Operand::Property(owner, property) => {
            let (kind, x) = find(owner, known, view);
            Some(match (property, kind) {
                (Property::Value, _) => {
                    let change = Row::at(x);
                    store.changed_value(change, store.changes.field.get(change))
                }
                (Property::Id, Kind::Event) => Value::String(events.id.get(Row::at(x))),
                (Property::Id, _) => Value::String(objects.id.get(Row::at(x))),
                (Property::Time, _) => Value::Time(events.time.get(Row::at(x))),
                (Property::Activity, _) => {
                    Value::String(store.activities.get(events.activity.get(Row::at(x))))
                }
                (Property::OType, _) => {
                    Value::String(store.otypes.get(objects.otype.get(Row::at(x))))
                }
                (Property::Qualifier, kind) => {
                    let qualifier = match kind {
                        Kind::Link => store.links.qualifier.get(Row::at(x)),
                        _ => store.relations.qualifier.get(Row::at(x)),
                    };
                    Value::String(store.qualifiers.get(qualifier?))
                }
            })
        }
    }
}
