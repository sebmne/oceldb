//! What to find in a log, as plain data.
//!
//! Names stay text until the engine looks them up in a log.

use std::fmt;
use std::sync::Arc;

use crate::{DataType, Timestamp};

/// The way from all records of one kind to others.
///
/// It says what to find and never how. The direction and the order of the
/// work are decided by the plan.
#[derive(Clone, Debug)]
pub(crate) struct Path {
    pub(crate) start: Kind,
    pub(crate) steps: Vec<Step>,
}

/// A kind of record.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Kind {
    Event,
    Object,
    Link,
    Relation,
}

impl Kind {
    /// The columns that every record of this kind has.
    pub(crate) fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Event => &["id", "activity", "time"],
            Self::Object => &["id", "otype"],
            Self::Link => &["event", "object", "qualifier"],
            Self::Relation => &["source", "target", "qualifier"],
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
        })
    }
}

/// One step of a path.
#[derive(Clone, Debug)]
pub(crate) enum Step {
    /// From records to the links or relations that belong to them.
    Preimage(End),
    /// From links or relations to the records at one end.
    Image(End),
    /// Only the records for which the condition is true.
    Keep(Scope, Arc<Test>),
    Repeat(Arc<Repeat>),
    /// Keeps the current record of each row.
    Bind(Bound),
}

/// A path from object to object that is followed again and again.
#[derive(Clone, Debug)]
pub(crate) struct Repeat {
    /// The object that each repetition starts at.
    pub(crate) start: Scope,
    /// The record that the path starts at. It has to be the same one.
    pub(crate) origin: Scope,
    pub(crate) path: Path,
    pub(crate) max_depth: usize,
}

/// The function from a link or relation to the record at one end.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum End {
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
    pub(crate) fn kind(self) -> Kind {
        match self {
            Self::Event => Kind::Event,
            Self::Object | Self::Source | Self::Target => Kind::Object,
        }
    }

    /// The kind of record that has this end.
    pub(crate) fn edge(self) -> Kind {
        match self {
            Self::Event | Self::Object => Kind::Link,
            Self::Source | Self::Target => Kind::Relation,
        }
    }

    /// The other end of the same link or relation.
    pub(crate) fn opposite(self) -> Self {
        match self {
            Self::Event => Self::Object,
            Self::Object => Self::Event,
            Self::Source => Self::Target,
            Self::Target => Self::Source,
        }
    }
}

impl Path {
    pub(crate) fn new(start: Kind) -> Self {
        let steps = Vec::new();
        Self { start, steps }
    }

    /// This path with one more step.
    pub(crate) fn then(&self, step: Step) -> Self {
        let mut path = self.clone();
        path.steps.push(step);
        path
    }

    /// The kind of record at the end.
    pub(crate) fn end(&self) -> Kind {
        self.steps
            .iter()
            .rev()
            .find_map(Step::end)
            .unwrap_or(self.start)
    }
}

impl Step {
    /// The kind of record this step leads to, unless it stays the same.
    pub(crate) fn end(&self) -> Option<Kind> {
        match self {
            Self::Preimage(end) => Some(end.edge()),
            Self::Image(end) => Some(end.kind()),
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
    pub(crate) fn new() -> Self {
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
pub(crate) enum Test {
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
    /// The test is true for any value that the attribute ever had.
    Any(Owner, Field, Scope, Box<Test>),
    /// All of these, or at least one of them.
    Combine(Connective, Vec<Test>),
    Not(Box<Test>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Connective {
    And,
    Or,
}

/// One side of a comparison.
#[derive(Clone, Debug)]
pub(crate) enum Operand {
    Literal(Literal),
    Property(Owner, Property),
    /// An attribute of an event.
    Value(Owner, Field),
    /// An attribute of an object at a point in time.
    ValueAt(Owner, Field, Box<Operand>),
    /// A time moved by a number of microseconds.
    Shifted(Box<Operand>, i64),
}

#[derive(Clone, Debug)]
pub(crate) enum Literal {
    Integer(i64),
    Float(f64),
    Boolean(bool),
    String(String),
    Time(Timestamp),
}

/// The record whose property is read.
#[derive(Clone, Debug)]
pub(crate) enum Owner {
    /// The record under test in this scope.
    Tested(Scope),
    /// The records that a path has reached. They have no single value.
    Reached,
    /// The record of this kind that `bind` kept under this name.
    Bound(String, Kind),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Property {
    Id,
    Activity,
    OType,
    Time,
    Qualifier,
    /// The value itself, if the values of an attribute are tested.
    Value,
}

/// An attribute, by name and type.
#[derive(Clone, Debug)]
pub(crate) struct Field {
    pub(crate) name: String,
    /// `None` accepts any type, if all declarations share it.
    pub(crate) data_type: Option<DataType>,
    /// Whether to skip declarations of other types instead of reporting them.
    pub(crate) typed: bool,
}

/// A name for the current record, and what to include in the result.
#[derive(Clone, Debug)]
pub(crate) struct Bound {
    pub(crate) name: String,
    pub(crate) included: Vec<Included>,
}

/// An attribute of a bound record as a column.
#[derive(Clone, Debug)]
pub(crate) struct Included {
    pub(crate) field: Field,
    /// The point in time, for an attribute of an object.
    pub(crate) time: Option<Operand>,
}
