//! What to find in a log, as plain data.
//!
//! Names stay text until the engine looks them up in a log.

// Public for `oceldb::plain`, which the documentation leaves out.
#![allow(missing_docs)]

use std::fmt;
use std::sync::Arc;

use crate::{DataType, Timestamp};

/// The way from all records of one kind to others.
///
/// It says what to find and never how. The direction and the order of the
/// work are decided by the plan.
#[derive(Clone, Debug)]
pub struct Path {
    pub start: Kind,
    pub steps: Vec<Step>,
}

/// A kind of record.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Event,
    Object,
    Link,
    Relation,
    /// Two events that follow each other directly in the trace of an object.
    /// The log does not record it.
    Pair,
}

/// A record that belongs to a pair: its object, its first or its second event.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Place {
    Object,
    Source,
    Target,
}

impl Place {
    pub fn kind(self) -> Kind {
        match self {
            Self::Object => Kind::Object,
            Self::Source | Self::Target => Kind::Event,
        }
    }
}

impl Kind {
    /// The columns that every record of this kind has.
    pub fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Event => &["id", "activity", "time"],
            Self::Object => &["id", "otype"],
            Self::Link => &["event", "object", "qualifier"],
            Self::Relation => &["source", "target", "qualifier"],
            Self::Pair => &[
                "object.id",
                "object.otype",
                "source.id",
                "source.activity",
                "source.time",
                "target.id",
                "target.activity",
                "target.time",
            ],
        }
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Event => "event",
            Self::Object => "object",
            Self::Link => "link",
            Self::Relation => "relation",
            Self::Pair => "pair",
        })
    }
}

/// One step of a path.
#[derive(Clone, Debug)]
pub enum Step {
    /// From records to the links or relations that belong to them.
    Preimage(End),
    /// From links or relations to the records at one end.
    Image(End),
    /// From links to those of the same objects at other events.
    Turn(Turn),
    /// From objects to the event at this place of their traces, from zero on.
    Nth(usize, Trace),
    /// From objects to the last event of their traces.
    Last(Trace),
    /// From objects to the pairs of their traces.
    Pairs(Trace),
    /// From pairs to their objects, or to one of their events.
    At(Place),
    /// Only the records for which the condition is true.
    Keep(Scope, Arc<Test>),
    Repeat(Arc<Repeat>),
    /// Keeps the current record of each row.
    Bind(Bound),
}

/// Which events of an object belong to its trace: those for which all of these
/// conditions are true. Each one has its own name for the event under test.
#[derive(Clone, Debug, Default)]
pub struct Trace(pub Vec<(Scope, Arc<Test>)>);

/// A path from object to object that is followed again and again.
#[derive(Clone, Debug)]
pub struct Repeat {
    /// The object that each repetition starts at.
    pub start: Scope,
    /// The record that the path starts at. It has to be the same one.
    pub origin: Scope,
    pub path: Path,
    pub max_depth: usize,
}

/// The other events of an object that a turn leads to, seen from one of them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Turn {
    /// The one directly after it.
    Next,
    /// The one directly before it.
    Previous,
    /// All after it.
    Later,
    /// All before it.
    Earlier,
}

impl Turn {
    /// The way back.
    pub fn opposite(self) -> Self {
        match self {
            Self::Next => Self::Previous,
            Self::Previous => Self::Next,
            Self::Later => Self::Earlier,
            Self::Earlier => Self::Later,
        }
    }
}

/// The function from a link or relation to the record at one end.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum End {
    /// `L → E`
    Event,
    /// `L → O`
    Object,
    /// `R → O`
    Source,
    /// `R → O`
    Target,
}

impl End {
    /// The kind of record at this end.
    pub fn kind(self) -> Kind {
        match self {
            Self::Event => Kind::Event,
            Self::Object | Self::Source | Self::Target => Kind::Object,
        }
    }

    /// The kind of record that has this end.
    pub fn edge(self) -> Kind {
        match self {
            Self::Event | Self::Object => Kind::Link,
            Self::Source | Self::Target => Kind::Relation,
        }
    }

    /// The other end of the same link or relation.
    pub fn opposite(self) -> Self {
        match self {
            Self::Event => Self::Object,
            Self::Object => Self::Event,
            Self::Source => Self::Target,
            Self::Target => Self::Source,
        }
    }
}

impl Path {
    pub fn new(start: Kind) -> Self {
        let steps = Vec::new();
        Self { start, steps }
    }

    /// This path with one more step.
    pub fn then(&self, step: Step) -> Self {
        let mut path = self.clone();
        path.steps.push(step);
        path
    }

    /// The kind of record at the end.
    pub fn end(&self) -> Kind {
        self.steps
            .iter()
            .rev()
            .find_map(Step::end)
            .unwrap_or(self.start)
    }
}

impl Step {
    /// The kind of record this step leads to, unless it stays the same.
    pub fn end(&self) -> Option<Kind> {
        match self {
            Self::Preimage(end) => Some(end.edge()),
            Self::Image(end) => Some(end.kind()),
            Self::Turn(_) => Some(Kind::Link),
            Self::Pairs(_) => Some(Kind::Pair),
            Self::Nth(..) | Self::Last(_) => Some(Kind::Event),
            Self::At(place) => Some(place.kind()),
            Self::Repeat(_) => Some(Kind::Object),
            Self::Keep(..) | Self::Bind(_) => None,
        }
    }
}

/// The origin of a path inside a condition: the record under test.
///
/// Every condition has its own scope, so a path cannot use the record of a
/// condition that does not surround it.
#[derive(Clone, Debug)]
pub struct Scope(Arc<()>);

impl Scope {
    // Each scope is a new one, which `default()` would hide.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(Arc::new(()))
    }
}

impl PartialEq for Scope {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// What a condition says about a record.
#[derive(Clone, Debug)]
pub enum Test {
    /// The value equals one of the others.
    In(Operand, Vec<Operand>),
    /// The first value comes before the second.
    Less(Operand, Operand),
    /// The first value comes before the second or equals it.
    LessOrEqual(Operand, Operand),
    IsNull(Operand),
    /// The path from the record of this scope reaches a number of distinct
    /// records in this range.
    Count(Scope, Path, usize, usize),
    /// The test is true for any value that the attribute ever had. It is under
    /// test in this scope.
    Any(Owner, Field, Scope, Box<Test>),
    /// All of these, or at least one of them.
    Combine(Connective, Vec<Test>),
    Not(Box<Test>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Connective {
    And,
    Or,
}

/// One side of a comparison.
#[derive(Clone, Debug)]
pub enum Operand {
    Literal(Literal),
    /// The value under test in this scope, see [`Test::Any`].
    Tested(Scope),
    Property(Owner, Property),
    /// An attribute of an event.
    Value(Owner, Field),
    /// An attribute of an object at a point in time.
    ValueAt(Owner, Field, Box<Operand>),
    /// A time moved by a number of microseconds.
    Shifted(Box<Operand>, i64),
}

impl Operand {
    /// The time moved by a number of microseconds. Several shifts become one.
    pub fn shifted(self, by: i64) -> Self {
        match self {
            Self::Shifted(time, first) => Self::Shifted(time, first.saturating_add(by)),
            time => Self::Shifted(Box::new(time), by),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Literal {
    Integer(i64),
    Float(f64),
    Boolean(bool),
    String(String),
    Time(Timestamp),
}

/// The record whose property is read.
#[derive(Clone, Debug)]
pub enum Owner {
    /// The record at the end of a path from the one under test in this scope.
    /// Each step leads from a record to at most one other. If there is none,
    /// its properties are undefined.
    Tested(Scope, Path),
    /// The record of this kind that `bind` kept under this name.
    Bound(String, Kind),
}

impl Owner {
    pub fn kind(&self) -> Kind {
        match self {
            Self::Tested(_, path) => path.end(),
            Self::Bound(_, kind) => *kind,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Property {
    Id,
    Activity,
    OType,
    Time,
    Qualifier,
}

/// An attribute, by name and type.
#[derive(Clone, Debug)]
pub struct Field {
    pub name: String,
    /// `None` accepts any type, if all declarations share it.
    pub data_type: Option<DataType>,
    /// Whether to skip declarations of other types instead of reporting them.
    pub typed: bool,
}

// The records whose properties a condition reads, also those that its paths
// read on their way. One at the end of a path comes after those that this path
// reads itself.

impl Test {
    pub fn owners<'t>(&'t self, visit: &mut dyn FnMut(&'t Owner)) {
        match self {
            Self::In(value, others) => {
                value.owners(visit);
                others.iter().for_each(|other| other.owners(visit));
            }
            Self::Less(a, b) | Self::LessOrEqual(a, b) => {
                a.owners(visit);
                b.owners(visit);
            }
            Self::IsNull(value) => value.owners(visit),
            Self::Count(_, path, ..) => path.owners(visit),
            Self::Any(owner, _, _, test) => {
                owner.owners(visit);
                test.owners(visit);
            }
            Self::Combine(_, parts) => parts.iter().for_each(|part| part.owners(visit)),
            Self::Not(test) => test.owners(visit),
        }
    }
}

impl Operand {
    fn owners<'t>(&'t self, visit: &mut dyn FnMut(&'t Owner)) {
        match self {
            Self::Literal(_) | Self::Tested(_) => {}
            Self::Property(owner, _) | Self::Value(owner, _) => owner.owners(visit),
            Self::ValueAt(owner, _, time) => {
                owner.owners(visit);
                time.owners(visit);
            }
            Self::Shifted(time, _) => time.owners(visit),
        }
    }
}

impl Owner {
    fn owners<'t>(&'t self, visit: &mut dyn FnMut(&'t Owner)) {
        if let Self::Tested(_, path) = self {
            path.owners(visit);
        }
        visit(self);
    }
}

impl Path {
    fn owners<'t>(&'t self, visit: &mut dyn FnMut(&'t Owner)) {
        for step in &self.steps {
            match step {
                Step::Nth(_, trace) | Step::Last(trace) | Step::Pairs(trace) => {
                    trace.0.iter().for_each(|(_, test)| test.owners(visit));
                }
                Step::Keep(_, test) => test.owners(visit),
                Step::Repeat(repeat) => repeat.path.owners(visit),
                Step::Preimage(_) | Step::Image(_) | Step::Turn(_) | Step::At(_) => {}
                Step::Bind(_) => unreachable!("a condition binds no record"),
            }
        }
    }
}

/// A name for the current record, and what to include in the result.
#[derive(Clone, Debug)]
pub struct Bound {
    pub name: String,
    pub included: Vec<Included>,
}

/// An attribute of a bound record as a column.
#[derive(Clone, Debug)]
pub struct Included {
    pub field: Field,
    /// The point in time, for an attribute of an object.
    pub time: Option<Operand>,
}
