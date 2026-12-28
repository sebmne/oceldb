//! Random logs and random paths.

use std::collections::HashSet;
use std::sync::Arc;

use crate::expr::language::{
    Bound, Connective, End, Field, Kind, Literal, Operand, Owner, Path, Place, Property, Repeat,
    Scope, Step, Test, Trace, Turn,
};
use crate::{DataType, EffectiveTime, OCEL, Timestamp, Value};

/// A small generator, so that every round can be repeated from its number.
pub(super) struct Random(u64);

impl Random {
    pub(super) fn new(round: u64) -> Self {
        Self(round.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    /// A number below `n`.
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }

    pub(super) fn pick<T: Clone>(&mut self, all: &[T]) -> T {
        all[self.below(all.len() as u64) as usize].clone()
    }
}

/// A small log in which times, links and values often coincide.
pub(super) fn log(r: &mut Random) -> OCEL {
    let (events, objects) = (5 + r.below(60), 3 + r.below(25));
    let mut b = OCEL::builder()
        .event_field("pay", "n", DataType::Integer)
        .event_field("ship", "n", DataType::Integer)
        .object_field("order", "p", DataType::Integer)
        .object_field("item", "p", DataType::Integer);
    for i in 0..events {
        let activity = r.pick(&["pay", "ship", "pack"]);
        let id = format!("e{i}");
        b = b.event(
            &id,
            activity,
            Timestamp::from_unix_micros(r.below(30) as i64),
        );
        if activity != "pack" && r.below(3) > 0 {
            b = b.event_value(&id, "n", Value::Integer(r.below(6) as i64));
        }
    }
    for i in 0..objects {
        let id = format!("o{i}");
        let otype = r.pick(&["order", "item", "truck"]);
        b = b.object(&id, otype);
        if otype != "truck" {
            for k in 0..r.below(3) {
                let at = Timestamp::from_unix_micros((k * 10 + r.below(10)) as i64);
                b = b.object_value(
                    &id,
                    "p",
                    EffectiveTime::from(at),
                    Value::Integer(r.below(6) as i64),
                );
            }
        }
    }
    let mut seen = HashSet::new();
    for _ in 0..r.below(events * 3) {
        let (e, o, q) = (
            r.below(events),
            r.below(objects),
            r.pick(&[None, Some("a"), Some("b")]),
        );
        if seen.insert((0, e, o, q)) {
            b = b.link(&format!("e{e}"), &format!("o{o}"), q);
        }
    }
    for _ in 0..r.below(objects * 2) {
        let (x, y, q) = (
            r.below(objects),
            r.below(objects),
            r.pick(&[None, Some("a"), Some("b")]),
        );
        if seen.insert((1, x, y, q)) {
            b = b.relation(&format!("o{x}"), &format!("o{y}"), q);
        }
    }
    b.build().unwrap()
}

const PLACES: [Place; 3] = [Place::Object, Place::Source, Place::Target];

/// The records that can be read, from the innermost to the outermost. Those that
/// belong to a tested one come after it.
pub(super) type Around = Vec<(Owner, Kind)>;

/// Adds a tested record, and the single records that a path leads to from there.
fn inside(r: &mut Random, scope: &Scope, kind: Kind, around: &Around, depth: u64) -> Around {
    let tested = Path::new(kind);
    let ends = match kind {
        Kind::Event | Kind::Object => vec![],
        Kind::Link => [End::Event, End::Object].map(Step::Image).to_vec(),
        Kind::Relation => [End::Source, End::Target].map(Step::Image).to_vec(),
        Kind::Pair => PLACES.map(Step::At).to_vec(),
    };
    let mut paths = vec![tested.clone()];
    paths.extend(ends.into_iter().map(|end| tested.then(end)));
    for path in paths.clone() {
        if path.end() == Kind::Object && r.below(2) == 0 {
            let trace = trace(r, around, depth.saturating_sub(1));
            paths.push(path.then(one_of(r, trace)));
        }
    }
    let owner = |path: Path| (path.end(), Owner::Tested(scope.clone(), path));
    let single = paths.into_iter().map(owner);
    let mut inside: Around = single.map(|(kind, owner)| (owner, kind)).collect();
    inside.extend_from_slice(around);
    inside
}

/// The step to a single event of a trace.
fn one_of(r: &mut Random, trace: Trace) -> Step {
    match r.below(2) {
        0 => Step::Nth(r.below(3) as usize, trace),
        _ => Step::Last(trace),
    }
}

/// The scope of a tested record, unless this is one that belongs to it.
fn tested(owner: &Owner) -> Option<&Scope> {
    match owner {
        Owner::Tested(scope, path) if path.steps.is_empty() => Some(scope),
        _ => None,
    }
}

fn text(s: &str) -> Operand {
    Operand::Literal(Literal::String(s.into()))
}

fn field(name: &str) -> Field {
    Field {
        name: name.into(),
        data_type: None,
        typed: false,
    }
}

fn time(r: &mut Random, around: &Around) -> Operand {
    let events: Vec<_> = around
        .iter()
        .filter(|(_, kind)| *kind == Kind::Event)
        .collect();
    let time = match events.is_empty() || r.below(4) == 0 {
        true => Operand::Literal(Literal::Time(Timestamp::from_unix_micros(
            r.below(30) as i64
        ))),
        false => Operand::Property(r.pick(&events).0.clone(), Property::Time),
    };
    match r.below(4) {
        0 => Operand::Shifted(Box::new(time), r.below(11) as i64 - 5),
        _ => time,
    }
}

fn number(r: &mut Random, around: &Around) -> Operand {
    let (owner, kind) = r.pick(around);
    match kind {
        Kind::Event => Operand::Value(owner, field("n")),
        Kind::Object => Operand::ValueAt(owner, field("p"), Box::new(time(r, around))),
        _ => Operand::Literal(Literal::Integer(r.below(6) as i64)),
    }
}

fn test(r: &mut Random, around: &Around, depth: u64) -> Test {
    let (owner, kind) = if r.below(4) == 0 {
        r.pick(around)
    } else {
        around[0].clone()
    };
    let mut members = around.clone();
    members.retain(|(other, _)| match (tested(&owner), other) {
        (Some(scope), Owner::Tested(s, path)) => s == scope && !path.steps.is_empty(),
        _ => false,
    });
    // A pair has no properties of its own.
    let (owner, kind) = match kind == Kind::Pair || r.below(2) == 0 {
        true if !members.is_empty() => r.pick(&members),
        _ => (owner, kind),
    };
    match r.below(if depth == 0 { 6 } else { 14 }) {
        0 | 1 => {
            let (of, names): (_, &[&str]) = match kind {
                Kind::Event if r.below(4) == 0 => (Property::Id, &["e1", "e2", "e3", "x"]),
                Kind::Event => (Property::Activity, &["pay", "ship", "pack"]),
                Kind::Object if r.below(4) == 0 => (Property::Id, &["o1", "o2", "x"]),
                Kind::Object => (Property::OType, &["order", "item", "truck"]),
                _ => (Property::Qualifier, &["a", "b", "x"]),
            };
            let names = (0..r.below(3)).map(|_| text(r.pick(names))).collect();
            Test::In(Operand::Property(owner, of), names)
        }
        2 => {
            let same: Vec<_> = around.iter().filter(|(_, k)| *k == kind).collect();
            let other = r.pick(&same).0.clone();
            Test::In(
                Operand::Property(owner, id(kind)),
                vec![Operand::Property(other, id(kind))],
            )
        }
        3 | 6 | 7 => {
            let (a, b) = (time(r, around), time(r, around));
            if r.below(2) == 0 {
                Test::Less(a, b)
            } else {
                Test::LessOrEqual(a, b)
            }
        }
        4 => {
            let (a, b) = (number(r, around), number(r, around));
            match r.below(3) {
                0 => Test::Less(a, b),
                1 => Test::LessOrEqual(a, b),
                _ => {
                    let any =
                        |r: &mut Random| Operand::Literal(Literal::Integer(r.below(6) as i64));
                    let constants = (0..r.below(4)).map(|_| any(r));
                    Test::In(a, constants.chain([b]).collect())
                }
            }
        }
        5 => match kind {
            Kind::Object => {
                let scope = Scope::new();
                let value = Operand::Tested(scope.clone());
                let test = Test::Less(value, number(r, around));
                Test::Any(owner, field("p"), scope, Box::new(test))
            }
            Kind::Event if r.below(4) == 0 => {
                Test::IsNull(Operand::Property(owner, Property::Activity))
            }
            Kind::Event => Test::IsNull(Operand::Value(owner, field("n"))),
            _ => Test::IsNull(Operand::Property(owner, Property::Qualifier)),
        },
        8 => Test::Not(Box::new(test(r, around, depth - 1))),
        9 => {
            let connective = r.pick(&[Connective::And, Connective::Or]);
            Test::Combine(
                connective,
                (0..1 + r.below(3))
                    .map(|_| test(r, around, depth - 1))
                    .collect(),
            )
        }
        _ => {
            let tested: Vec<_> = around
                .iter()
                .filter_map(|(owner, kind)| Some((tested(owner)?.clone(), *kind)))
                .collect();
            let (scope, kind) = if r.below(5) == 0 {
                r.pick(&tested)
            } else {
                tested[0].clone()
            };
            let path = path(r, kind, around, depth - 1, false);
            let (min, max) = r.pick(&[
                (1, usize::MAX),
                (1, usize::MAX),
                (1, usize::MAX),
                (0, 0),
                (2, usize::MAX),
                (1, 1),
                (0, 2),
                (2, 3),
            ]);
            Test::Count(scope, path, min, max)
        }
    }
}

fn id(kind: Kind) -> Property {
    match kind {
        Kind::Event | Kind::Object => Property::Id,
        _ => Property::Qualifier,
    }
}

/// A path of a few steps. `around` holds the records that it can read, and
/// `depth` limits how many paths are inside of each other.
pub(super) fn path(r: &mut Random, start: Kind, around: &Around, depth: u64, binds: bool) -> Path {
    let mut path = Path::new(start);
    let mut around = around.clone();
    let mut names = 0;
    for _ in 0..1 + r.below(4) {
        let kind = path.end();
        match r.below(if binds { 7 } else { 6 }) {
            0..3 => path = step(r, path, kind, &around, depth),
            6 => {
                names += 1;
                let name = format!("b{names}");
                path = path.then(Step::Bind(Bound {
                    name: name.clone(),
                    included: vec![],
                }));
                // A pair can be bound, but nothing reads it by its name.
                if kind != Kind::Pair {
                    around.insert(0, (Owner::Bound(name, kind), kind));
                }
                path = step(r, path, kind, &around, depth);
            }
            3 if kind == Kind::Object && depth > 0 => {
                let start = Scope::new();
                let inside = inside(r, &start, Kind::Object, &around, depth);
                let mut inner = step(r, Path::new(Kind::Object), Kind::Object, &inside, depth);
                while inner.end() != Kind::Object {
                    let kind = inner.end();
                    inner = step(r, inner, kind, &inside, depth);
                }
                if r.below(2) == 0 {
                    inner = keep(r, inner, &inside, depth - 1);
                }
                let max_depth = r.pick(&[1, 2, usize::MAX]);
                path = path.then(Step::Repeat(Arc::new(Repeat {
                    origin: start.clone(),
                    start,
                    path: inner,
                    max_depth,
                })));
            }
            _ => path = keep(r, path, &around, depth),
        }
    }
    path
}

pub(super) fn keep(r: &mut Random, path: Path, around: &Around, depth: u64) -> Path {
    let scope = Scope::new();
    let inside = inside(r, &scope, path.end(), around, depth);
    let test = test(r, &inside, depth);
    path.then(Step::Keep(scope, Arc::new(test)))
}

/// The whole trace of an object, or a part of it.
fn trace(r: &mut Random, around: &Around, depth: u64) -> Trace {
    let filters = (0..r.below(3)).map(|_| {
        let scope = Scope::new();
        let inside = inside(r, &scope, Kind::Event, around, depth);
        let test = match r.below(2) {
            0 => test(r, &inside, depth.saturating_sub(1)),
            // Cuts off one end.
            _ => {
                let at = Operand::Property(inside[0].0.clone(), Property::Time);
                let time = time(r, &inside);
                match r.below(4) {
                    0 => Test::Less(at, time),
                    1 => Test::LessOrEqual(at, time),
                    2 => Test::Less(time, at),
                    _ => Test::LessOrEqual(time, at),
                }
            }
        };
        (scope, Arc::new(test))
    });
    Trace(filters.collect())
}

fn step(r: &mut Random, path: Path, kind: Kind, around: &Around, depth: u64) -> Path {
    if kind == Kind::Object && r.below(3) == 0 {
        let trace = trace(r, around, depth);
        return path.then(match r.below(2) {
            0 => one_of(r, trace),
            _ => Step::Pairs(trace),
        });
    }
    let (out, to) = match kind {
        Kind::Event => (End::Event, End::Object),
        Kind::Object => r.pick(&[
            (End::Object, End::Event),
            (End::Object, End::Event),
            (End::Source, End::Target),
            (End::Target, End::Source),
        ]),
        Kind::Link if r.below(2) == 0 => {
            return path.then(Step::Turn(r.pick(&[
                Turn::Next,
                Turn::Previous,
                Turn::Later,
                Turn::Earlier,
            ])));
        }
        Kind::Link => return path.then(Step::Image(r.pick(&[End::Event, End::Object]))),
        Kind::Pair => return path.then(Step::At(r.pick(&PLACES))),
        Kind::Relation => return path.then(Step::Image(r.pick(&[End::Source, End::Target]))),
    };
    let path = path.then(Step::Preimage(out));
    if r.below(4) == 0 {
        path
    } else {
        path.then(Step::Image(to))
    }
}
