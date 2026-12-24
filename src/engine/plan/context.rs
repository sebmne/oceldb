//! Find what a condition refers to: records, declarations and names.

use std::cell::OnceCell;
use std::rc::Rc;

use super::attribute::Declarations;
use super::{Column, Values};
use crate::Value;
use crate::algebra::{A, FE, FO, Log, Sublog, T};
use crate::engine::PlanError;
use crate::engine::path::{Included, Kind, Literal, Operand, Owner, Property, Scope};

/// The most records that a condition can choose from.
const MAX_DEPTH: usize = 64;

/// A log, and the records before the current path that a condition can read.
#[derive(Clone)]
pub(super) struct Context<'a> {
    pub(super) log: &'a Log,
    /// The part of the log that a path can use, unless it is the whole log.
    pub(super) left: Option<&'a Sublog>,
    /// Bound records first, then those under test, from the outermost to
    /// the innermost.
    levels: Vec<(Level<'a>, Table)>,
}

/// How a condition refers to a record.
#[derive(Clone)]
enum Level<'a> {
    Tested(&'a Scope),
    Bound(&'a str),
}

/// What a condition tests.
#[derive(Clone)]
pub(crate) enum Table {
    Records(Kind),
    /// The values of an object attribute, inside `any`.
    Values(Rc<Attribute>),
}

/// An attribute of objects. Its values are read when they are needed.
pub(crate) struct Attribute {
    pub(crate) fields: Declarations<FO>,
    pub(crate) values: OnceCell<Values>,
}

impl From<Kind> for Table {
    fn from(kind: Kind) -> Self {
        Self::Records(kind)
    }
}

/// One side of a comparison. A depth of zero is the tested record, one is
/// the one before it, from the condition around it or from a bound record, and so on.
pub(crate) enum Side<'a> {
    Value(Value<'a>),
    Property(usize, Table, Property),
    /// An attribute of an event.
    Event(usize, Declarations<FE>),
    /// An attribute of an object at a time.
    Object(usize, Declarations<FO>, Box<Side<'a>>),
    /// A time moved by a number of microseconds.
    Shifted(Box<Side<'a>>, i64),
}

impl Side<'_> {
    /// The records it reads, with one bit for each depth.
    pub(super) fn reads(&self) -> u64 {
        match self {
            Self::Value(_) => 0,
            Self::Property(depth, ..) | Self::Event(depth, _) => 1 << depth,
            Self::Object(depth, _, time) => 1 << depth | time.reads(),
            Self::Shifted(time, _) => time.reads(),
        }
    }
}

impl<'a> Context<'a> {
    pub(super) fn new(log: &'a Log, left: Option<&'a Sublog>) -> Self {
        let levels = Vec::new();
        Self { log, left, levels }
    }

    /// Enters one more condition.
    pub(super) fn within(
        &self,
        scope: &'a Scope,
        table: impl Into<Table>,
    ) -> Result<Self, PlanError> {
        self.with(Level::Tested(scope), table.into())
    }

    /// Makes a record readable for all that follows on the main path.
    pub(super) fn bind(&self, name: &'a str, kind: Kind) -> Result<Self, PlanError> {
        let is_used = |(level, _): &(Level<'_>, _)| matches!(level, Level::Bound(n) if *n == name);
        let reason = match name {
            "" => "a bound record needs a name that is not empty".into(),
            _ if name.contains('.') => format!("the name {name:?} contains a dot"),
            _ if self.levels.iter().any(is_used) => format!("two records are bound as {name:?}"),
            _ => return self.with(Level::Bound(name), kind.into()),
        };
        Err(PlanError::Invalid(reason))
    }

    fn with(&self, level: Level<'a>, table: Table) -> Result<Self, PlanError> {
        if self.levels.len() == MAX_DEPTH {
            let reason = format!("more than {MAX_DEPTH} nested filters and bound records");
            return Err(PlanError::Invalid(reason));
        }
        let mut inner = self.clone();
        inner.levels.push((level, table));
        Ok(inner)
    }

    /// Finds the attributes to add for the record that was bound last.
    pub(super) fn included(
        &self,
        kind: Kind,
        included: &'a [Included],
    ) -> Result<Vec<Column<'a>>, PlanError> {
        let mut columns: Vec<Column<'a>> = Vec::new();
        for Included { field, time } in included {
            let name = field.name.as_str();
            if kind.columns().contains(&name) || columns.iter().any(|c| c.name == name) {
                let reason = format!("a record has more than one column {name:?}");
                return Err(PlanError::Invalid(reason));
            }
            let (data_type, value) = match time {
                None => {
                    let fields = Declarations::find::<A>(field, self.log)?;
                    (fields.data_type(), Side::Event(0, fields))
                }
                Some(time) => {
                    let fields = Declarations::find::<T>(field, self.log)?;
                    let time = Box::new(self.side(time)?);
                    (fields.data_type(), Side::Object(0, fields, time))
                }
            };
            columns.push(Column {
                name,
                data_type,
                value,
            });
        }
        Ok(columns)
    }

    /// The kind of the record at this depth.
    pub(super) fn table(&self, depth: usize) -> &Table {
        &self.levels[self.levels.len() - 1 - depth].1
    }

    pub(super) fn side(&self, operand: &'a Operand) -> Result<Side<'a>, PlanError> {
        Ok(match operand {
            Operand::Literal(literal) => Side::Value(match literal {
                Literal::Integer(value) => Value::Integer(*value),
                Literal::Float(value) => Value::Float(*value),
                Literal::Boolean(value) => Value::Boolean(*value),
                Literal::String(value) => Value::String(value),
                Literal::Time(value) => Value::Time(*value),
            }),
            Operand::Property(owner, property) => {
                let depth = self.owner(owner)?;
                Side::Property(depth, self.table(depth).clone(), *property)
            }
            Operand::Value(owner, field) => {
                let depth = self.owner(owner)?;
                Side::Event(depth, Declarations::find::<A>(field, self.log)?)
            }
            Operand::ValueAt(owner, field, time) => {
                let (depth, time) = (self.owner(owner)?, self.side(time)?);
                let fields = Declarations::find::<T>(field, self.log)?;
                Side::Object(depth, fields, Box::new(time))
            }
            Operand::Shifted(time, by) => Side::Shifted(Box::new(self.side(time)?), *by),
        })
    }

    /// How many records further out the owner of a property is.
    pub(super) fn owner(&self, owner: &Owner) -> Result<usize, PlanError> {
        match owner {
            Owner::Tested(scope) => self.depth(scope),
            Owner::Reached => {
                let reason = "a property was read after a step, which can reach several \
                    records. Use a filter there, as in \
                    `o.events().filter(|e| e.activity().eq(\"pay\")).exists()`";
                Err(PlanError::Invalid(reason.into()))
            }
            Owner::Bound(name, kind) => {
                let bound = |(level, table): &(Level<'_>, Table)| {
                    matches!(level, Level::Bound(n) if n == name)
                        && matches!(table, Table::Records(k) if k == kind)
                };
                self.levels.iter().rev().position(bound).ok_or_else(|| {
                    let reason = format!("no {kind} was bound as {name:?} before it is read");
                    PlanError::Invalid(reason)
                })
            }
        }
    }

    pub(super) fn depth(&self, scope: &Scope) -> Result<usize, PlanError> {
        let tested = |(level, _): &(Level<'_>, _)| matches!(level, Level::Tested(s) if *s == scope);
        self.levels.iter().rev().position(tested).ok_or_else(|| {
            let reason = "a condition uses the record of a filter that is not around it";
            PlanError::Invalid(reason.into())
        })
    }
}
