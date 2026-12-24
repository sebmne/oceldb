//! From the language to the logical plan: finds in a log what a path refers
//! to.
//!
//! All errors arise here, before any record is read.

use super::constants::Constants;
use super::rules::{cheap_first, split_and};
use super::{Chain, Column, Comparison, Declarations, Part, Plan, Side, Step, Table, Test};
use crate::engine::PlanError;
use crate::expr::language::{
    self, Field, Included, Kind, Literal, Operand, Path, Property, Scope, Step as Written,
};
use crate::store::{EventFieldRow, Fields, ObjectFieldRow, Row, Rows, Store};
use crate::{DataType, Value};

/// The most records that a condition can choose from.
const MAX_DEPTH: usize = 64;

/// The tables of a log, and the records before the current path that a condition can read.
#[derive(Clone)]
struct Context<'a> {
    store: &'a Store,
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

impl<'a> Plan<'a> {
    pub(in crate::engine) fn new(path: &'a Path, store: &'a Store) -> Result<Self, PlanError> {
        let (mut chains, mut parts) = (Vec::new(), Vec::new());
        let mut context = Context::new(store);
        let mut start = path.start;
        let mut bindings = path.steps.iter().filter_map(|step| match step {
            Written::Bind(binding) => Some(binding),
            _ => None,
        });
        for steps in path.steps.split(|step| matches!(step, Written::Bind(_))) {
            // Conditions alone do not lead to another record.
            let is_bound = !chains.is_empty() && steps.iter().all(|step| step.end().is_none());
            chains.push(context.chain(start, steps)?);
            start = steps.iter().rev().find_map(Written::end).unwrap_or(start);
            let mut part = Part {
                name: None,
                kind: start,
                included: Vec::new(),
            };
            if let Some(binding) = bindings.next() {
                if is_bound {
                    let reason =
                        format!("the record bound as {:?} has a name already", binding.name);
                    return Err(PlanError::Invalid(reason));
                }
                context = context.bind(&binding.name, start)?;
                part.name = Some(&binding.name);
                part.included = context.included(start, &binding.included)?;
            } else if is_bound {
                continue;
            }
            parts.push(part);
        }
        Ok(Self { chains, parts })
    }
}

impl<'a> Context<'a> {
    fn new(store: &'a Store) -> Self {
        let levels = Vec::new();
        Self { store, levels }
    }

    /// Enters one more condition.
    fn within(&self, scope: &'a Scope, table: Table) -> Result<Self, PlanError> {
        self.with(Level::Tested(scope), table)
    }

    /// Makes a record readable for all that follows on the main path.
    fn bind(&self, name: &'a str, kind: Kind) -> Result<Self, PlanError> {
        let is_used = |(level, _): &(Level<'_>, _)| matches!(level, Level::Bound(n) if *n == name);
        let reason = match name {
            "" => "a bound record needs a name that is not empty".into(),
            _ if name.contains('.') => format!("the name {name:?} contains a dot"),
            _ if self.levels.iter().any(is_used) => format!("two records are bound as {name:?}"),
            _ => return self.with(Level::Bound(name), Table::Records(kind)),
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
    fn included(&self, kind: Kind, included: &'a [Included]) -> Result<Vec<Column<'a>>, PlanError> {
        let mut columns: Vec<Column<'a>> = Vec::new();
        for Included { field, time } in included {
            let name = field.name.as_str();
            if kind.columns().contains(&name) || columns.iter().any(|c| c.name == name) {
                let reason = format!("a record has more than one column {name:?}");
                return Err(PlanError::Invalid(reason));
            }
            let (data_type, value) = match time {
                None => {
                    let fields = self.event_fields(field)?;
                    (fields.data_type, Side::Event(0, fields))
                }
                Some(time) => {
                    let fields = self.object_fields(field)?;
                    let time = Box::new(self.time(time)?);
                    (fields.data_type, Side::Object(0, fields, time))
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
    fn table(&self, depth: usize) -> &Table {
        &self.levels[self.levels.len() - 1 - depth].1
    }

    fn side(&self, operand: &'a Operand) -> Result<Side<'a>, PlanError> {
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
                Side::Property(depth, *self.table(depth), *property)
            }
            Operand::Value(owner, field) => {
                let depth = self.owner(owner)?;
                Side::Event(depth, self.event_fields(field)?)
            }
            Operand::ValueAt(owner, field, time) => {
                let (depth, time) = (self.owner(owner)?, self.time(time)?);
                let fields = self.object_fields(field)?;
                Side::Object(depth, fields, Box::new(time))
            }
            Operand::Shifted(time, by) => Side::Shifted(Box::new(self.time(time)?), *by),
        })
    }

    fn time(&self, operand: &'a Operand) -> Result<Side<'a>, PlanError> {
        let side = self.side(operand)?;
        match side.data_type() {
            DataType::Time => Ok(side),
            other => {
                let reason = format!("a time is needed here, not a value of type {other}");
                Err(PlanError::Invalid(reason))
            }
        }
    }

    /// Two values that have an order.
    fn ordered(&self, a: &'a Operand, b: &'a Operand) -> Result<(Side<'a>, Side<'a>), PlanError> {
        let (mut a, mut b) = (self.side(a)?, self.side(b)?);
        let data_type = a.unify(&mut b)?;
        if matches!(data_type, DataType::Boolean | DataType::String) {
            let reason = format!("values of type {data_type} have no order");
            return Err(PlanError::Invalid(reason));
        }
        Ok((a, b))
    }

    /// How many records further out the owner of a property is.
    fn owner(&self, owner: &language::Owner) -> Result<usize, PlanError> {
        match owner {
            language::Owner::Tested(scope) => self.depth(scope),
            language::Owner::Reached => {
                let reason = "a property was read after a step, which can reach several \
                    records. Use a filter there, as in \
                    `o.events().filter(|e| e.activity().eq(\"pay\")).exists()`";
                Err(PlanError::Invalid(reason.into()))
            }
            language::Owner::Bound(name, kind) => {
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

    fn depth(&self, scope: &Scope) -> Result<usize, PlanError> {
        let tested = |(level, _): &(Level<'_>, _)| matches!(level, Level::Tested(s) if *s == scope);
        self.levels.iter().rev().position(tested).ok_or_else(|| {
            let reason = "a condition uses the record of a filter that is not around it";
            PlanError::Invalid(reason.into())
        })
    }
}

impl<'a> Context<'a> {
    fn chain(&self, start: Kind, written: &'a [Written]) -> Result<Chain<'a>, PlanError> {
        let (mut end, mut steps) = (start, Vec::new());
        for step in written {
            end = step.end().unwrap_or(end);
            match step {
                Written::Preimage(of) => steps.push(Step::Out(*of)),
                Written::Image(to) => steps.push(Step::To(*to)),
                Written::Keep(scope, test) => {
                    let inner = self.within(scope, Table::Records(end))?;
                    split_and(inner.test(test)?, &mut steps);
                }
                Written::Repeat(repeat) => {
                    let inner = self.within(&repeat.start, Table::Records(Kind::Object))?;
                    if inner.depth(&repeat.origin)? != 0 {
                        let reason = "a repeated step has to start at the record it receives";
                        return Err(PlanError::Invalid(reason.into()));
                    }
                    let chain = inner.chain(repeat.path.start, &repeat.path.steps)?;
                    steps.push(Step::Repeat(chain, repeat.max_depth));
                }
                Written::Bind(_) => unreachable!("a path is divided where it binds a record"),
            }
        }
        cheap_first(&mut steps);
        Ok(Chain { start, steps })
    }

    fn test(&self, test: &'a language::Test) -> Result<Test<'a>, PlanError> {
        Ok(match test {
            language::Test::Not(test) => Test::Not(Box::new(self.test(test)?)),
            language::Test::Combine(connective, parts) => {
                let parts = parts.iter().map(|part| self.test(part));
                Test::Combine(*connective, parts.collect::<Result<_, _>>()?)
            }
            language::Test::Any(owner, field, scope, test) => {
                let (depth, fields) = (self.owner(owner)?, self.object_fields(field)?);
                let table = Table::Values(fields.data_type);
                let test = self.within(scope, table)?.test(test)?;
                Test::Any(depth, fields, Box::new(test))
            }
            language::Test::Count(scope, path, min, max) => Test::Count {
                depth: self.depth(scope)?,
                chain: self.chain(path.start, &path.steps)?,
                min: *min,
                max: *max,
            },
            language::Test::In(value, others) => Test::Compare(self.one_of(value, others)?),
            language::Test::Less(a, b) => {
                let (a, b) = self.ordered(a, b)?;
                Test::Compare(Comparison::Less(a, b))
            }
            language::Test::LessOrEqual(a, b) => {
                let (a, b) = self.ordered(a, b)?;
                Test::Compare(Comparison::LessOrEqual(a, b))
            }
            language::Test::IsNull(value) => Test::Compare(Comparison::IsNull(self.side(value)?)),
        })
    }

    fn one_of(
        &self,
        value: &'a Operand,
        others: &'a [Operand],
    ) -> Result<Comparison<'a>, PlanError> {
        let mut value = self.side(value)?;
        let others = others.iter().map(|other| self.side(other));
        let mut others = others.collect::<Result<Vec<_>, _>>()?;
        for other in &mut others {
            value.unify(other)?;
        }
        if others.is_empty() {
            return Ok(Comparison::Always(false));
        }
        let names = others.iter().map(|other| match other {
            Side::Value(Value::String(name)) => Some(*name),
            _ => None,
        });
        Ok(match (&value, names.collect::<Option<Vec<_>>>()) {
            (&Side::Property(depth, Table::Records(kind), property), Some(names)) => {
                let found = self.positions(property, kind, &names)?;
                match property {
                    Property::Id => Comparison::Is(depth, found),
                    _ => Comparison::Has(depth, kind, found),
                }
            }
            _ => {
                let constants = others.iter().filter_map(|other| match other {
                    Side::Value(constant) => Some(*constant),
                    _ => None,
                });
                let constants = Constants::new(constants.collect());
                others.retain(|other| !matches!(other, Side::Value(_)));
                Comparison::In(value, constants, others)
            }
        })
    }

    /// The rows with these names, in order. Only an unknown activity or
    /// object type is an error.
    fn positions(&self, of: Property, kind: Kind, names: &[&str]) -> Result<Vec<u32>, PlanError> {
        let store = self.store;
        let mut found = Vec::new();
        for &name in names {
            let row = match (of, kind) {
                (Property::Id, Kind::Event) => store.events.id.find(name).map(Row::pos),
                (Property::Id, _) => store.objects.id.find(name).map(Row::pos),
                (Property::Activity, _) => store.activities.find(name).map(Row::pos),
                (Property::OType, _) => store.otypes.find(name).map(Row::pos),
                _ => store.qualifiers.find(name).map(Row::pos),
            };
            match (row, of) {
                (Some(row), _) => found.push(row),
                (None, Property::Activity) => return Err(PlanError::UnknownActivity(name.into())),
                (None, Property::OType) => return Err(PlanError::UnknownOType(name.into())),
                (None, _) => {}
            }
        }
        found.sort_unstable();
        found.dedup();
        Ok(found)
    }

    fn event_fields(&self, field: &Field) -> Result<Declarations<EventFieldRow>, PlanError> {
        find(
            field,
            self.store.activities.rows(),
            &self.store.event_fields,
        )
    }

    fn object_fields(&self, field: &Field) -> Result<Declarations<ObjectFieldRow>, PlanError> {
        find(field, self.store.otypes.rows(), &self.store.object_fields)
    }
}

// Rust cannot compare values of different types, but Python can write it.
impl Side<'_> {
    fn data_type(&self) -> DataType {
        match self {
            Self::Value(Value::Integer(_)) => DataType::Integer,
            Self::Value(Value::Float(_)) => DataType::Float,
            Self::Value(Value::Boolean(_)) => DataType::Boolean,
            Self::Value(Value::String(_)) => DataType::String,
            Self::Value(Value::Time(_)) => DataType::Time,
            Self::Property(_, _, Property::Time) | Self::Shifted(..) => DataType::Time,
            Self::Property(_, Table::Values(data_type), _) => *data_type,
            Self::Property(..) => DataType::String,
            Self::Event(_, fields) => fields.data_type,
            Self::Object(_, fields, _) => fields.data_type,
        }
    }

    /// Finds the type that both sides have. An integer that was written next
    /// to a float means the float.
    fn unify(&mut self, other: &mut Self) -> Result<DataType, PlanError> {
        self.widen(other.data_type());
        other.widen(self.data_type());
        let (a, b) = (self.data_type(), other.data_type());
        if a != b {
            let reason = format!("a value of type {a} is compared with one of type {b}");
            return Err(PlanError::Invalid(reason));
        }
        Ok(a)
    }

    /// Integers that a float cannot hold exactly stay as they are.
    fn widen(&mut self, to: DataType) {
        if let (Self::Value(Value::Integer(value)), DataType::Float) = (&*self, to) {
            let float = *value as f64;
            if float as i128 == i128::from(*value) {
                *self = Self::Value(Value::Float(float));
            }
        }
    }
}

/// Finds the declarations that an attribute name refers to.
fn find<K: Row, F: Row>(
    field: &Field,
    owners: Rows<'_, K>,
    declared: &Fields<K, F>,
) -> Result<Declarations<F>, PlanError> {
    let name = || field.name.clone();
    let type_of = |f| declared.data_type.get(f);
    let mut fields: Vec<_> = owners.map(|x| declared.find(x, &field.name)).collect();
    let mut types = fields.iter().flatten().map(|&f| type_of(f));
    let Some(first) = types.next() else {
        return Err(PlanError::UnknownField(name()));
    };
    if !field.typed && types.any(|other| other != first) {
        return Err(PlanError::AmbiguousField(name()));
    }
    let data_type = field.data_type.unwrap_or(first);
    for found in &mut fields {
        *found = found.filter(|&f| type_of(f) == data_type);
    }
    if fields.iter().all(Option::is_none) {
        let (name, expected) = (name(), data_type);
        return Err(PlanError::FieldTypeMismatch { name, expected });
    }
    Ok(Declarations { fields, data_type })
}
