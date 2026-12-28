//! Answers a path in the simplest way there is.
//!
//! It follows the definitions word by word, reads every link for every step
//! and shares no decision with the engine.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use crate::engine::view::View;
use crate::expr::language::{
    Connective, End, Kind, Literal, Operand, Owner, Path, Place, Property, Scope, Step, Test,
    Trace, Turn,
};
use crate::store::{EventRow, ObjectRow, Row, Rows};
use crate::{Timestamp, Value};

/// A kind of record. Pairs also have the trace that they are from.
type Of<'p> = (Kind, Option<&'p Trace>);

/// The records that can be read, and what they are called.
type Known<'p> = Vec<(Name, Of<'p>, u32)>;

/// What a condition calls a record, or a value of an attribute.
#[derive(Clone, PartialEq)]
enum Name {
    Tested(Scope),
    Bound(String),
}

/// The kind of record that a step leads to.
fn next<'p>(step: &'p Step, of: Of<'p>) -> Of<'p> {
    match step {
        Step::Pairs(trace) => (Kind::Pair, Some(trace)),
        step => step.end().map_or(of, |kind| (kind, None)),
    }
}

/// The bound records of each row, followed by the one at its end. The link of
/// a pair is followed by its second event.
pub(super) fn rows(path: &Path, view: View<'_>) -> Vec<Vec<u32>> {
    let starts = view.all(path.start).to_vec();
    let mut rows: BTreeSet<(Vec<u32>, u32)> = starts.into_iter().map(|x| (vec![], x)).collect();
    let mut of = (path.start, None);
    let (mut names, mut is_bound) = (Vec::new(), false);
    let known = |names: &[(Name, _)], bound: &[u32]| -> Known<'_> {
        let known = names.iter().zip(bound);
        known
            .map(|((name, of), &x)| (name.clone(), *of, x))
            .collect()
    };
    for step in &path.steps {
        if let Step::Bind(bound) = step {
            names.push((Name::Bound(bound.name.clone()), of));
            let bind = |(mut bound, x): (Vec<_>, _)| {
                bound.push(x);
                (bound, x)
            };
            rows = rows.into_iter().map(bind).collect();
            is_bound = true;
            continue;
        }
        let mut found = BTreeSet::new();
        for (bound, x) in rows {
            let ends = after(step, of, x, &known(&names, &bound), view);
            found.extend(ends.into_iter().map(|y| (bound.clone(), y)));
        }
        rows = found;
        of = next(step, of);
        is_bound &= step.end().is_none();
    }
    // The last record is not repeated if it has a name.
    let mut kinds: Vec<_> = names.iter().map(|(_, of)| *of).collect();
    kinds.extend((!is_bound).then_some(of));
    let row = |(mut bound, x): (Vec<_>, _)| {
        bound.extend((!is_bound).then_some(x));
        let mut row = Vec::new();
        for (i, (&x, (_, trace))) in bound.iter().zip(&kinds).enumerate() {
            row.push(x);
            row.extend(trace.map(|trace| target(x, trace, &known(&names[..i], &bound), view)));
        }
        row
    };
    rows.into_iter().map(row).collect()
}

/// The records that a path leads to from one record.
fn ends(path: &Path, of: Of<'_>, x: u32, known: &Known<'_>, view: View<'_>) -> BTreeSet<u32> {
    let (mut found, mut of) = (BTreeSet::from([x]), of);
    for step in &path.steps {
        let ends = found
            .into_iter()
            .flat_map(|x| after(step, of, x, known, view));
        found = ends.collect();
        of = next(step, of);
    }
    found
}

/// The records that one step leads to from one record.
fn after(step: &Step, of: Of<'_>, x: u32, known: &Known<'_>, view: View<'_>) -> BTreeSet<u32> {
    match step {
        Step::Preimage(end) => {
            let is_left = |l: &u32| view.left(*end).is_none_or(|left| left.contains(*l));
            let edges = (0u32..).zip(view.ends(*end)).filter(|&(_, &y)| y == x);
            edges.map(|(l, _)| l).filter(is_left).collect()
        }
        Step::Image(end) => BTreeSet::from([view.ends(*end)[x as usize]]),
        Step::Nth(n, trace) => {
            let events = links_by_event(x, trace, known, view).into_keys();
            events.skip(*n).take(1).collect()
        }
        Step::Last(trace) => {
            let events = links_by_event(x, trace, known, view).into_keys();
            events.last().into_iter().collect()
        }
        Step::Pairs(trace) => {
            let links = links_by_event(x, trace, known, view);
            let sources = links.values().take(links.len().saturating_sub(1));
            sources.map(|links| links[0]).collect()
        }
        Step::At(place) => BTreeSet::from([match place {
            Place::Object => view.ends(End::Object)[x as usize],
            Place::Source => view.ends(End::Event)[x as usize],
            Place::Target => target(x, of.1.expect("the trace of a pair"), known, view),
        }]),
        Step::Turn(turn) => {
            let event = view.ends(End::Event)[x as usize];
            let object = view.ends(End::Object)[x as usize];
            let links = links_by_event(object, &Trace::default(), known, view);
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
            known.push((Name::Tested(scope.clone()), of, x));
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
                    known.push((Name::Tested(repeat.start.clone()), of, x));
                    next.extend(ends(&repeat.path, of, x, &known, view));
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
fn links_by_event(
    object: u32,
    trace: &Trace,
    known: &Known<'_>,
    view: View<'_>,
) -> BTreeMap<u32, Vec<u32>> {
    let mut links: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let ends = view.ends(End::Event).iter().zip(view.ends(End::Object));
    for (link, (&event, &o)) in (0..).zip(ends) {
        if o == object && view.left(End::Event).is_none_or(|left| left.contains(link)) {
            links.entry(event).or_default().push(link);
        }
    }
    links.retain(|&event, _| {
        trace.0.iter().all(|(scope, test)| {
            let mut known = known.clone();
            known.push((Name::Tested(scope.clone()), (Kind::Event, None), event));
            answer(test, &known, view) == Some(true)
        })
    });
    links
}

/// The second event of the pair that a link stands for.
fn target(link: u32, trace: &Trace, known: &Known<'_>, view: View<'_>) -> u32 {
    let event = view.ends(End::Event)[link as usize];
    let object = view.ends(End::Object)[link as usize];
    let links = links_by_event(object, trace, known, view);
    *links.range(event + 1..).next().expect("a next event").0
}

/// `None` if the answer is unknown.
fn answer<'v>(test: &'v Test, known: &Known<'_>, view: View<'v>) -> Option<bool> {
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
            let count = ends_from(scope, path, known, view).len();
            Some((*min..=*max).contains(&count))
        }
        Test::Any(owner, field, scope, test) => {
            let store = view.store;
            let object = ObjectRow::at(find(owner, known, view)?);
            let field = store
                .object_fields
                .find(store.objects.otype.get(object), &field.name)?;
            any(Rows::from(store.history(object, field)).map(|change| {
                let mut known = known.clone();
                known.push((
                    Name::Tested(scope.clone()),
                    (Kind::Object, None),
                    change.pos(),
                ));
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

/// The record or value of this name.
fn called<'p>(name: &Name, known: &Known<'p>) -> (Of<'p>, u32) {
    let found = known.iter().find(|(other, ..)| other == name);
    found.map(|&(_, of, x)| (of, x)).expect("a known record")
}

/// The records that a path leads to from the one under test in a scope.
fn ends_from(scope: &Scope, path: &Path, known: &Known<'_>, view: View<'_>) -> BTreeSet<u32> {
    let (of, x) = called(&Name::Tested(scope.clone()), known);
    ends(path, of, x, known, view)
}

fn find(owner: &Owner, known: &Known<'_>, view: View<'_>) -> Option<u32> {
    match owner {
        Owner::Tested(scope, path) => {
            let found = ends_from(scope, path, known, view);
            assert!(found.len() <= 1, "a single record");
            found.first().copied()
        }
        Owner::Bound(name, _) => Some(called(&Name::Bound(name.clone()), known).1),
    }
}

fn time(of: &Operand, known: &Known<'_>, view: View<'_>) -> Option<Timestamp> {
    match read(of, known, view)? {
        Value::Time(time) => Some(time),
        _ => unreachable!("only times are used as times"),
    }
}

/// Whether there is such a record, whose type declares the attribute.
fn can_have(of: &Operand, known: &Known<'_>, view: View<'_>) -> bool {
    let store = view.store;
    let found = |owner| find(owner, known, view);
    match of {
        Operand::Property(owner, _) => found(owner).is_some(),
        Operand::Value(owner, field) => found(owner).is_some_and(|event| {
            let activity = store.events.activity.get(EventRow::at(event));
            store.event_fields.find(activity, &field.name).is_some()
        }),
        Operand::ValueAt(owner, field, at) => found(owner).is_some_and(|object| {
            let otype = store.objects.otype.get(ObjectRow::at(object));
            let field = store.object_fields.find(otype, &field.name);
            field.is_some() && time(at, known, view).is_some()
        }),
        _ => true,
    }
}

fn read<'v>(of: &'v Operand, known: &Known<'_>, view: View<'v>) -> Option<Value<'v>> {
    let store = view.store;
    let (events, objects) = (&store.events, &store.objects);
    match of {
        Operand::Literal(Literal::Integer(value)) => Some(Value::Integer(*value)),
        Operand::Literal(Literal::Float(value)) => Some(Value::Float(*value)),
        Operand::Literal(Literal::Boolean(value)) => Some(Value::Boolean(*value)),
        Operand::Literal(Literal::String(value)) => Some(Value::String(value)),
        Operand::Literal(Literal::Time(value)) => Some(Value::Time(*value)),
        Operand::Shifted(moved, by) => {
            let moved = time(moved, known, view)?.as_unix_micros();
            Some(Value::Time(Timestamp::from_unix_micros(moved + by)))
        }
        Operand::Value(owner, field) => {
            let event = EventRow::at(find(owner, known, view)?);
            let field = store
                .event_fields
                .find(events.activity.get(event), &field.name)?;
            store.event_value(event, field)
        }
        Operand::ValueAt(owner, field, at) => {
            let object = ObjectRow::at(find(owner, known, view)?);
            let field = store
                .object_fields
                .find(objects.otype.get(object), &field.name)?;
            store.value_at(object, field, time(at, known, view)?)
        }
        Operand::Tested(scope) => {
            let change = Row::at(called(&Name::Tested(scope.clone()), known).1);
            Some(store.changed_value(change, store.changes.field.get(change)))
        }
        Operand::Property(owner, property) => {
            let x = find(owner, known, view)?;
            Some(match (property, owner.kind()) {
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
