//! The logical plan: what to find, with every name resolved in a log.
//!
//! It has the same steps and conditions as the language of a path. It says
//! nothing about how to find the records.

//   mod.rs         the plan
//   bind.rs        builds it from the language. All errors arise here
//   constants.rs   finds a value in a list
//   rules.rs       the order in which conditions are tested

mod bind;
mod constants;
mod rules;

use self::constants::Constants;
use crate::expr::language::{Connective, End, Kind, Property, Turn};
use crate::store::{EventFieldRow, ObjectFieldRow, Row};
use crate::{DataType, Value};

/// A path that cannot fail anymore.
///
/// Every `bind` divides it. The first part is followed for all starts
/// together, the others for each row of bound records on its own.
pub(super) struct Plan<'a> {
    /// Each one adds a record to a row. It starts at the record that the chain
    /// with this number has added.
    pub(super) chains: Vec<(usize, Chain<'a>)>,
    /// The records of a row in the result.
    pub(super) parts: Vec<Part<'a>>,
}

/// One record of every row, which becomes several columns.
pub(crate) struct Part<'a> {
    /// The chain that has added it. For a pair, the next one adds its second
    /// event.
    pub(in crate::engine) chain: usize,
    /// Its name, unless it is the last record and not bound.
    pub(crate) name: Option<&'a str>,
    pub(crate) kind: Kind,
    /// Attributes after the columns that every record has.
    pub(crate) included: Vec<Column<'a>>,
}

/// An attribute that becomes a column of the result.
pub(crate) struct Column<'a> {
    pub(crate) name: &'a str,
    pub(crate) data_type: DataType,
    pub(in crate::engine) value: Side<'a>,
}

/// The way from records of one kind to others.
pub(super) struct Chain<'a> {
    pub(super) start: Kind,
    pub(super) steps: Vec<Step<'a>>,
}

pub(super) enum Step<'a> {
    /// From records to their links or relations.
    Out(End),
    /// From links or relations to the records at one end.
    To(End),
    /// From links to those of the same objects at other events of the trace.
    Turn(Turn, Trace<'a>),
    /// From objects to the event at this place of their traces.
    Nth(usize, Trace<'a>),
    /// From objects to the last event of their traces.
    Last(Trace<'a>),
    /// From objects to the pairs of their traces. The first link of an event
    /// stands for the pair that begins with it.
    Pairs(Trace<'a>),
    Keep(Test<'a>),
    /// 1 to a number of repetitions.
    Repeat(Chain<'a>, usize),
}

/// Which events of an object belong to its trace: those for which all of these
/// tests are true.
pub(super) type Trace<'a> = Vec<Test<'a>>;

/// What has to be true of a record.
///
/// Conditions refer to records by their depth. The record under test has
/// depth zero, the one before it depth one, and so on. The one before is
/// from the condition around it, or was bound.
pub(super) enum Test<'a> {
    Compare(Comparison<'a>),
    /// Whether the condition holds for any value of an attribute.
    Any(Record, Declarations<ObjectFieldRow>, Box<Test<'a>>),
    /// Whether the path from a record leads to a number of distinct records.
    Count {
        depth: usize,
        chain: Chain<'a>,
        min: usize,
        max: usize,
    },
    /// Whether the condition holds together with one more record, to which the
    /// path from the one at this depth leads. Without such a record, every
    /// comparison that reads it is unknown.
    With(usize, Chain<'a>, Box<Test<'a>>),
    Combine(Connective, Vec<Test<'a>>),
    Not(Box<Test<'a>>),
}

/// A test that only reads values. A missing value makes the answer unknown.
pub(super) enum Comparison<'a> {
    Always(bool),
    /// Whether a record is one of these.
    Is(usize, Vec<u32>),
    /// Whether the activity, type or qualifier is one of these.
    Has(usize, Kind, Vec<u32>),
    /// Whether a value equals a constant or another value.
    In(Side<'a>, Constants<'a>, Vec<Side<'a>>),
    Less(Side<'a>, Side<'a>),
    LessOrEqual(Side<'a>, Side<'a>),
    IsNull(Side<'a>),
}

/// One side of a comparison.
#[derive(Clone)]
pub(super) enum Side<'a> {
    Value(Value<'a>),
    /// The value of this type that is under test at this depth, inside `any`.
    Tested(usize, DataType),
    /// A property of a record of this kind.
    Property(Record, Kind, Property),
    /// An attribute of an event.
    Event(Record, Declarations<EventFieldRow>),
    /// An attribute of an object at a time.
    Object(Record, Declarations<ObjectFieldRow>, Box<Side<'a>>),
    /// A time moved by a number of microseconds.
    Shifted(Box<Side<'a>>, i64),
}

/// The record whose value a condition reads.
#[derive(Clone, Copy)]
pub(super) struct Record {
    pub(super) depth: usize,
    /// If it is not the link or relation at this depth but a record at one of
    /// its ends, which end that is.
    pub(super) end: Option<End>,
}

/// The declaration of one attribute for each activity or object type.
#[derive(Clone)]
pub(super) struct Declarations<F> {
    fields: Vec<Option<F>>,
    /// The one type of all these declarations.
    pub(super) data_type: DataType,
}

impl<F: Row> Declarations<F> {
    /// The declaration of this activity or object type, if it has one.
    #[inline]
    pub(super) fn of(&self, owner: impl Row) -> Option<F> {
        self.fields[owner.index()]
    }
}

// Which records a part of the plan reads, with one bit for each depth. A path
// inside a condition starts one level further out than its own conditions.

impl Chain<'_> {
    pub(super) fn reads(&self) -> u64 {
        let reads = self.steps.iter().map(|step| match step {
            Step::Out(_) | Step::To(_) => 0,
            Step::Turn(_, trace) | Step::Nth(_, trace) | Step::Last(trace) | Step::Pairs(trace) => {
                reads(trace) >> 1
            }
            Step::Keep(test) => test.reads() >> 1,
            Step::Repeat(chain, _) => chain.reads() >> 1,
        });
        reads.fold(0, |all, reads| all | reads)
    }
}

fn reads(trace: &Trace<'_>) -> u64 {
    trace.iter().fold(0, |all, test| all | test.reads())
}

impl Test<'_> {
    pub(super) fn reads(&self) -> u64 {
        match self {
            Self::Compare(comparison) => comparison.reads(),
            Self::Any(record, _, test) => record.reads() | test.reads() >> 1,
            Self::Count { depth, chain, .. } => 1 << depth | chain.reads(),
            Self::With(depth, chain, test) => 1 << depth | chain.reads() | test.reads() >> 1,
            Self::Combine(_, parts) => parts.iter().fold(0, |all, part| all | part.reads()),
            Self::Not(test) => test.reads(),
        }
    }
}

impl Comparison<'_> {
    pub(super) fn reads(&self) -> u64 {
        match self {
            Self::Always(_) => 0,
            Self::Is(depth, _) | Self::Has(depth, ..) => 1 << depth,
            Self::In(value, _, others) => {
                others.iter().fold(value.reads(), |all, o| all | o.reads())
            }
            Self::Less(a, b) | Self::LessOrEqual(a, b) => a.reads() | b.reads(),
            Self::IsNull(value) => value.reads(),
        }
    }
}

impl Record {
    fn reads(self) -> u64 {
        1 << self.depth
    }

    /// The same record, seen from one level further out.
    fn outside(self) -> Option<Self> {
        let depth = self.depth.checked_sub(1)?;
        Some(Self { depth, ..self })
    }
}

impl Side<'_> {
    pub(super) fn reads(&self) -> u64 {
        match self {
            Self::Value(_) => 0,
            Self::Tested(depth, _) => 1 << depth,
            Self::Property(record, ..) | Self::Event(record, _) => record.reads(),
            Self::Object(record, _, time) => record.reads() | time.reads(),
            Self::Shifted(time, _) => time.reads(),
        }
    }

    /// The same value, seen from one level further out. This fails if it
    /// reads the record under test.
    pub(super) fn outside(&self) -> Option<Self> {
        Some(match self {
            Self::Value(value) => Self::Value(*value),
            Self::Tested(depth, data_type) => Self::Tested(depth.checked_sub(1)?, *data_type),
            Self::Property(record, kind, of) => Self::Property(record.outside()?, *kind, *of),
            Self::Event(record, fields) => Self::Event(record.outside()?, fields.clone()),
            Self::Object(record, fields, time) => {
                let (record, time) = (record.outside()?, time.outside()?);
                Self::Object(record, fields.clone(), Box::new(time))
            }
            Self::Shifted(time, by) => Self::Shifted(Box::new(time.outside()?), *by),
        })
    }
}
