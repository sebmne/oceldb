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
use crate::expr::language::{Connective, End, Kind, Property};
use crate::store::{EventFieldRow, ObjectFieldRow, Row};
use crate::{DataType, Value};

/// A path that cannot fail anymore.
///
/// Every `bind` divides it. The first part is followed for all starts
/// together, the others for each row of bound records on its own.
pub(super) struct Plan<'a> {
    pub(super) chains: Vec<Chain<'a>>,
    /// The records of a row in the result.
    pub(super) parts: Vec<Part<'a>>,
}

/// One record of every row, which becomes several columns.
pub(crate) struct Part<'a> {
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
    Keep(Test<'a>),
    /// 1 to a number of repetitions.
    Repeat(Chain<'a>, usize),
}

/// What has to be true of a record.
///
/// Conditions refer to records by their depth. The record under test has
/// depth zero, the one before it depth one, and so on. The one before is
/// from the condition around it, or was bound.
pub(super) enum Test<'a> {
    Compare(Comparison<'a>),
    /// Whether the condition holds for any value of an attribute.
    Any(usize, Declarations<ObjectFieldRow>, Box<Test<'a>>),
    /// Whether the path from a record leads to a number of distinct records.
    Count {
        depth: usize,
        chain: Chain<'a>,
        min: usize,
        max: usize,
    },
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
    Property(usize, Table, Property),
    /// An attribute of an event.
    Event(usize, Declarations<EventFieldRow>),
    /// An attribute of an object at a time.
    Object(usize, Declarations<ObjectFieldRow>, Box<Side<'a>>),
    /// A time moved by a number of microseconds.
    Shifted(Box<Side<'a>>, i64),
}

/// What a condition tests.
#[derive(Clone, Copy)]
pub(super) enum Table {
    Records(Kind),
    /// The values of an object attribute of this type, inside `any`.
    Values(DataType),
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
            Step::Keep(test) => test.reads() >> 1,
            Step::Repeat(chain, _) => chain.reads() >> 1,
        });
        reads.fold(0, |all, reads| all | reads)
    }
}

impl Test<'_> {
    pub(super) fn reads(&self) -> u64 {
        match self {
            Self::Compare(comparison) => comparison.reads(),
            Self::Any(depth, _, test) => 1 << depth | test.reads() >> 1,
            Self::Count { depth, chain, .. } => 1 << depth | chain.reads(),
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

impl Side<'_> {
    pub(super) fn reads(&self) -> u64 {
        match self {
            Self::Value(_) => 0,
            Self::Property(depth, ..) | Self::Event(depth, _) => 1 << depth,
            Self::Object(depth, _, time) => 1 << depth | time.reads(),
            Self::Shifted(time, _) => time.reads(),
        }
    }

    /// The same value, seen from one level further out. This fails if it
    /// reads the record under test.
    pub(super) fn outside(&self) -> Option<Self> {
        Some(match self {
            Self::Value(value) => Self::Value(*value),
            Self::Property(depth, table, of) => Self::Property(depth.checked_sub(1)?, *table, *of),
            Self::Event(depth, fields) => Self::Event(depth.checked_sub(1)?, fields.clone()),
            Self::Object(depth, fields, time) => {
                let (depth, time) = (depth.checked_sub(1)?, time.outside()?);
                Self::Object(depth, fields.clone(), Box::new(time))
            }
            Self::Shifted(time, by) => Self::Shifted(Box::new(time.outside()?), *by),
        })
    }
}
