//! From the language to the logical plan: finds in a log what a path refers
//! to.
//!
//! All errors arise here, before any record is read.

use std::ptr;

use super::constants::Constants;
use super::rules::{cheap_first, split_and};
use super::{Chain, Column, Comparison, Declarations, Part, Plan, Record, Side, Step, Test, Trace};
use crate::engine::PlanError;
use crate::expr::language::{
    self, End, Field, Included, Kind, Literal, Operand, Owner, Path, Place, Property, Scope,
    Step as Written, Turn,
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
    levels: Vec<Level<'a>>,
}

#[derive(Clone)]
struct Level<'a> {
    name: Name<'a>,
    /// If the record is a pair, the trace that it is from.
    trace: Option<&'a language::Trace>,
}

/// How a condition refers to a record, or to a value of an attribute.
#[derive(Clone)]
enum Name<'a> {
    Tested(&'a Scope),
    /// The value of this type under test in this scope.
    Value(&'a Scope, DataType),
    /// The record that a path from the one under test leads to. It has no other
    /// name than the place where the condition mentions it.
    Found(&'a Owner),
    Bound(&'a str, Kind),
    /// Only the plan itself uses the record.
    Hidden,
}

/// What a path has reached after some of its steps.
#[derive(Clone, Copy)]
struct Reached<'a> {
    kind: Kind,
    /// The trace that pairs are from.
    trace: Option<&'a language::Trace>,
}

impl<'a> Reached<'a> {
    fn after(self, step: &'a Written) -> Self {
        let trace = match step {
            Written::Pairs(trace) => Some(trace),
            _ => None,
        };
        step.end().map_or(self, |kind| Self { kind, trace })
    }
}

impl From<Kind> for Reached<'_> {
    fn from(kind: Kind) -> Self {
        Self { kind, trace: None }
    }
}

impl<'a> Plan<'a> {
    pub(in crate::engine) fn new(path: &'a Path, store: &'a Store) -> Result<Self, PlanError> {
        let (mut chains, mut parts) = (Vec::new(), Vec::new());
        let mut context = Context::new(store);
        let (mut from, mut reached) = (0, Reached::from(path.start));
        let mut bindings = path.steps.iter().filter_map(|step| match step {
            Written::Bind(binding) => Some(binding),
            _ => None,
        });
        for steps in path.steps.split(|step| matches!(step, Written::Bind(_))) {
            // Conditions alone do not lead to another record.
            let is_bound = !chains.is_empty() && steps.iter().all(|step| step.end().is_none());
            chains.push((from, context.chain(reached, steps)?));
            from = chains.len() - 1;
            reached = steps.iter().fold(reached, Reached::after);
            let mut part = Part {
                chain: from,
                name: None,
                kind: reached.kind,
                included: Vec::new(),
            };
            if let Some(binding) = bindings.next() {
                if is_bound {
                    let reason =
                        format!("the record bound as {:?} has a name already", binding.name);
                    return Err(PlanError::Invalid(reason));
                }
                context = context.bind(&binding.name, reached)?;
                part.name = Some(&binding.name);
                part.included = context.included(reached.kind, &binding.included)?;
            } else if is_bound {
                continue;
            }
            parts.push(part);
            // The second event of a pair becomes a record of its own.
            if let Some(trace) = reached.trace {
                if parts.last().is_some_and(|part| part.name.is_none()) {
                    context = context.with(Name::Hidden, None)?;
                }
                let (start, steps) = (Kind::Pair, context.to_target(trace)?.into());
                chains.push((from, Chain { start, steps }));
                context = context.with(Name::Hidden, None)?;
            }
        }
        Ok(Self { chains, parts })
    }
}

impl<'a> Context<'a> {
    fn new(store: &'a Store) -> Self {
        let levels = Vec::new();
        Self { store, levels }
    }

    /// Enters a condition for records that a path has reached.
    fn tested(&self, scope: &'a Scope, reached: Reached<'a>) -> Result<Self, PlanError> {
        self.with(Name::Tested(scope), reached.trace)
    }

    /// Makes a record readable for all that follows on the main path.
    fn bind(&self, name: &'a str, reached: Reached<'a>) -> Result<Self, PlanError> {
        let is_used = |level: &Level<'_>| matches!(level.name, Name::Bound(n, _) if n == name);
        let reason = match name {
            "" => "a bound record needs a name that is not empty".into(),
            _ if name.contains('.') => format!("the name {name:?} contains a dot"),
            _ if self.levels.iter().any(is_used) => format!("two records are bound as {name:?}"),
            _ => return self.with(Name::Bound(name, reached.kind), reached.trace),
        };
        Err(PlanError::Invalid(reason))
    }

    fn with(&self, name: Name<'a>, trace: Option<&'a language::Trace>) -> Result<Self, PlanError> {
        if self.levels.len() == MAX_DEPTH {
            let reason = format!("more than {MAX_DEPTH} nested filters and bound records");
            return Err(PlanError::Invalid(reason));
        }
        let mut inner = self.clone();
        inner.levels.push(Level { name, trace });
        Ok(inner)
    }

    /// Finds the attributes to add for the record that was bound last.
    fn included(&self, kind: Kind, included: &'a [Included]) -> Result<Vec<Column<'a>>, PlanError> {
        let mut columns: Vec<Column<'a>> = Vec::new();
        let record = Record {
            depth: 0,
            end: None,
        };
        for Included { field, time } in included {
            let name = field.name.as_str();
            if kind.columns().contains(&name) || columns.iter().any(|c| c.name == name) {
                let reason = format!("a record has more than one column {name:?}");
                return Err(PlanError::Invalid(reason));
            }
            let (data_type, value) = match time {
                None => {
                    let fields = self.event_fields(field)?;
                    (fields.data_type, Side::Event(record, fields))
                }
                Some(time) => {
                    let fields = self.object_fields(field)?;
                    let time = Box::new(self.time(time)?);
                    (fields.data_type, Side::Object(record, fields, time))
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

    /// The record at this depth.
    fn level(&self, depth: usize) -> &Level<'a> {
        &self.levels[self.levels.len() - 1 - depth]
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
            Operand::Tested(scope) => {
                let mut levels = (0..).zip(self.levels.iter().rev());
                let found = levels.find_map(|(depth, level)| match level.name {
                    Name::Value(s, data_type) if s == scope => Some(Side::Tested(depth, data_type)),
                    _ => None,
                });
                found.ok_or_else(not_around)?
            }
            Operand::Property(owner, property) => {
                Side::Property(self.record(owner)?, owner.kind(), *property)
            }
            Operand::Value(owner, field) => {
                let record = self.record(owner)?;
                Side::Event(record, self.event_fields(field)?)
            }
            Operand::ValueAt(owner, field, time) => {
                let (record, time) = (self.record(owner)?, self.time(time)?);
                let fields = self.object_fields(field)?;
                Side::Object(record, fields, Box::new(time))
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

    /// The record that a property belongs to.
    fn record(&self, owner: &Owner) -> Result<Record, PlanError> {
        let known = self.known(owner)?;
        Ok(known.expect("`test` comes after the records that it reads"))
    }

    /// The same, or `None` if a path still has to find the record.
    fn known(&self, owner: &Owner) -> Result<Option<Record>, PlanError> {
        let (depth, end) = match owner {
            Owner::Tested(scope, path) => {
                let depth = self.depth(scope)?;
                match path.steps[..] {
                    [] => (depth, None),
                    [Written::Image(end)] => (depth, Some(end)),
                    [Written::At(Place::Object)] => (depth, Some(End::Object)),
                    [Written::At(Place::Source)] => (depth, Some(End::Event)),
                    _ => {
                        let is_it =
                            |name: &Name<'_>| matches!(name, Name::Found(o) if ptr::eq(*o, owner));
                        return Ok(self.find(is_it).map(|depth| Record { depth, end: None }));
                    }
                }
            }
            Owner::Bound(name, kind) => {
                let is_it = |n: &Name<'_>| matches!(n, Name::Bound(n, k) if n == name && k == kind);
                let depth = self.find(is_it).ok_or_else(|| {
                    let reason = format!("no {kind} was bound as {name:?} before it is read");
                    PlanError::Invalid(reason)
                });
                (depth?, None)
            }
        };
        Ok(Some(Record { depth, end }))
    }

    /// The depth of the record under test in this scope.
    fn depth(&self, scope: &Scope) -> Result<usize, PlanError> {
        let is_it = |name: &Name<'_>| matches!(name, Name::Tested(s) if *s == scope);
        self.find(is_it).ok_or_else(not_around)
    }

    fn find(&self, is_it: impl Fn(&Name<'a>) -> bool) -> Option<usize> {
        self.levels
            .iter()
            .rev()
            .position(|level| is_it(&level.name))
    }
}

fn not_around() -> PlanError {
    PlanError::Invalid("a condition uses the record of a filter that is not around it".into())
}

impl<'a> Context<'a> {
    fn chain(&self, start: Reached<'a>, written: &'a [Written]) -> Result<Chain<'a>, PlanError> {
        let (mut reached, mut steps) = (start, Vec::new());
        for step in written {
            let before = reached;
            reached = before.after(step);
            match step {
                Written::Preimage(of) => steps.push(Step::Out(*of)),
                Written::Image(to) => steps.push(Step::To(*to)),
                Written::Turn(turn) => steps.push(Step::Turn(*turn, Trace::new())),
                Written::Nth(n, trace) => steps.push(Step::Nth(*n, self.trace(trace)?)),
                Written::Last(trace) => steps.push(Step::Last(self.trace(trace)?)),
                Written::Pairs(trace) => steps.push(Step::Pairs(self.trace(trace)?)),
                Written::At(Place::Object) => steps.push(Step::To(End::Object)),
                Written::At(Place::Source) => steps.push(Step::To(End::Event)),
                Written::At(Place::Target) => {
                    let trace = before.trace.expect("only pairs have a target");
                    steps.extend(self.to_target(trace)?);
                }
                Written::Keep(scope, test) => {
                    let tests = self.tests(scope, test, reached)?;
                    steps.extend(tests.into_iter().map(Step::Keep));
                }
                Written::Repeat(repeat) => {
                    let inner = self.tested(&repeat.start, Kind::Object.into())?;
                    if inner.depth(&repeat.origin)? != 0 {
                        let reason = "a repeated step has to start at the record it receives";
                        return Err(PlanError::Invalid(reason.into()));
                    }
                    let chain = inner.chain(repeat.path.start.into(), &repeat.path.steps)?;
                    steps.push(Step::Repeat(chain, repeat.max_depth));
                }
                Written::Bind(_) => unreachable!("a path is divided where it binds a record"),
            }
        }
        cheap_first(&mut steps);
        let start = start.kind;
        Ok(Chain { start, steps })
    }

    /// The way along a path from the record under test in this scope.
    fn way(&self, scope: &Scope, path: &'a Path) -> Result<(usize, Chain<'a>), PlanError> {
        let depth = self.depth(scope)?;
        let start = Reached {
            kind: path.start,
            trace: self.level(depth).trace,
        };
        Ok((depth, self.chain(start, &path.steps)?))
    }

    /// The conditions for the events of a trace.
    fn trace(&self, trace: &'a language::Trace) -> Result<Trace<'a>, PlanError> {
        let mut tests = Vec::new();
        for (scope, test) in &trace.0 {
            tests.extend(self.tests(scope, test, Kind::Event.into())?);
        }
        Ok(tests)
    }

    /// The way from a pair to its second event.
    fn to_target(&self, trace: &'a language::Trace) -> Result<[Step<'a>; 2], PlanError> {
        let next = Step::Turn(Turn::Next, self.trace(trace)?);
        Ok([next, Step::To(End::Event)])
    }

    /// The parts of a condition for records that a path has reached.
    fn tests(
        &self,
        scope: &'a Scope,
        test: &'a language::Test,
        reached: Reached<'a>,
    ) -> Result<Vec<Test<'a>>, PlanError> {
        let mut tests = Vec::new();
        split_and(self.tested(scope, reached)?.test(test)?, &mut tests);
        Ok(tests)
    }

    fn test(&self, test: &'a language::Test) -> Result<Test<'a>, PlanError> {
        // Each part finds the records that it reads, and no part needs those of
        // another one.
        let has_parts = matches!(test, language::Test::Not(_) | language::Test::Combine(..));
        if !has_parts && let Some(owner @ Owner::Tested(scope, path)) = self.not_found(test) {
            let (depth, chain) = self.way(scope, path)?;
            let inner = self.with(Name::Found(owner), None)?;
            return Ok(Test::With(depth, chain, Box::new(inner.test(test)?)));
        }
        Ok(match test {
            language::Test::Not(test) => Test::Not(Box::new(self.test(test)?)),
            language::Test::Combine(connective, parts) => {
                let parts = parts.iter().map(|part| self.test(part));
                Test::Combine(*connective, parts.collect::<Result<_, _>>()?)
            }
            language::Test::Any(owner, field, scope, test) => {
                let (record, fields) = (self.record(owner)?, self.object_fields(field)?);
                let value = self.with(Name::Value(scope, fields.data_type), None)?;
                Test::Any(record, fields, Box::new(value.test(test)?))
            }
            language::Test::Count(scope, path, min, max) => {
                let (depth, chain) = self.way(scope, path)?;
                Test::Count {
                    depth,
                    chain,
                    min: *min,
                    max: *max,
                }
            }
            language::Test::In(value, others) => self.one_of(value, others)?,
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

    /// The first record that a test reads and that a path still has to find.
    fn not_found(&self, test: &'a language::Test) -> Option<&'a Owner> {
        let mut first = None;
        test.owners(&mut |owner| {
            if first.is_none() && matches!(self.known(owner), Ok(None)) {
                first = Some(owner);
            }
        });
        first
    }

    fn one_of(&self, value: &'a Operand, others: &'a [Operand]) -> Result<Test<'a>, PlanError> {
        let names = others.iter().map(|other| match other {
            Operand::Literal(Literal::String(name)) => Some(name.as_str()),
            _ => None,
        });
        if let Operand::Property(owner, property) = value
            && !others.is_empty()
            && !matches!(property, Property::Time)
            && let Some(names) = names.collect::<Option<Vec<_>>>()
        {
            return self.named(owner, *property, &names);
        }
        let mut value = self.side(value)?;
        let others = others.iter().map(|other| self.side(other));
        let mut others = others.collect::<Result<Vec<_>, _>>()?;
        for other in &mut others {
            value.unify(other)?;
        }
        if others.is_empty() {
            return Ok(Test::Compare(Comparison::Always(false)));
        }
        let constants = others.iter().filter_map(|other| match other {
            Side::Value(constant) => Some(*constant),
            _ => None,
        });
        let constants = Constants::new(constants.collect());
        others.retain(|other| !matches!(other, Side::Value(_)));
        Ok(Test::Compare(Comparison::In(value, constants, others)))
    }

    /// Whether a record has one of these names. If it is at the end of the one
    /// under test, this is a path, which the plan can follow in both directions.
    fn named(&self, owner: &'a Owner, of: Property, names: &[&str]) -> Result<Test<'a>, PlanError> {
        let (kind, Record { depth, end }) = (owner.kind(), self.record(owner)?);
        let found = self.positions(of, kind, names)?;
        let is_it = |depth| {
            Test::Compare(match of {
                Property::Id => Comparison::Is(depth, found),
                _ => Comparison::Has(depth, kind, found),
            })
        };
        Ok(match end {
            None => is_it(depth),
            Some(end) => {
                let (start, steps) = (end.edge(), vec![Step::To(end)]);
                Test::With(depth, Chain { start, steps }, Box::new(is_it(0)))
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
            Self::Tested(_, data_type) => *data_type,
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
