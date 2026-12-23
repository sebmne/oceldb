//! Check role visibility, step directions and scalar types before reading
//! the OCEL. Resolving names against the catalogue comes afterwards.

use std::collections::{HashMap, HashSet};
use std::fmt;

use super::expr::{
    Attribute, Expr, MAX_PATH_DEPTH, Predicate, Property, RoleRef, Term, Test, TimeSource,
};
use super::{Included, Op, Plan, Retention, Role, Scan, Sort, Step};
use crate::DataType;
use crate::query::QueryError;
use crate::query::QueryError::InvalidPlan;

type Result<T> = std::result::Result<T, QueryError>;

impl fmt::Display for Sort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Event => "event",
            Self::Object => "object",
            Self::Link => "link",
            Self::Relation => "relation",
        })
    }
}

/// Only the main traversal introduces names. Validate references in order
/// before sharing this table with the planner. Names borrow the logical plan.
#[derive(Default)]
pub(in crate::engine::query) struct Symbols<'a> {
    usage: Vec<RoleUsage>,
    names: HashMap<&'a str, (Role, Sort)>,
}

/// Positions in validation order, including tests in nested paths.
/// Relative paths use these positions to identify independent suffixes.
#[derive(Clone, Copy, Default)]
pub(in crate::engine::query) struct RoleUsage {
    pub(in crate::engine::query) defined_at: usize,
    pub(in crate::engine::query) last_read: usize,
}

impl Symbols<'_> {
    pub(in crate::engine::query) fn usage(&self, role: Role) -> RoleUsage {
        self.usage[role.0]
    }

    pub(in crate::engine::query) fn resolve(&self, reference: &RoleRef) -> Result<Role> {
        match reference {
            RoleRef::Local(role) => Ok(*role),
            RoleRef::Named(name, expected) => match self.names.get(name.as_ref()) {
                Some((role, actual)) if expected == actual => Ok(*role),
                Some((_, actual)) => Err(InvalidPlan(format!(
                    "binding {name:?} has kind {actual}, expected {expected}"
                ))),
                None => Err(InvalidPlan(format!(
                    "unknown {expected} binding {name:?}. Call bind() before referring to it"
                ))),
            },
        }
    }
}

impl Plan {
    /// Check every branch and determine the final role even for an empty result.
    pub(in crate::engine::query) fn validate(&self) -> Result<(Role, Sort, Symbols<'_>)> {
        let (root, sort) = match self.scan {
            Scan::Events(role) => (role, Sort::Event),
            Scan::Objects(role) => (role, Sort::Object),
        };
        let mut scope = Scope {
            symbols: Symbols::default(),
            position: 0,
            slots: vec![Slot::Free; self.role_count],
            result: (root, sort),
            locals: Vec::new(),
        };
        scope.slots[root.0] = Slot::Visible(sort);
        scope.apply(&self.ops)?;
        Ok((scope.result.0, scope.result.1, scope.symbols))
    }
}

/// A projected role stays reserved for earlier instructions in the same path.
#[derive(Clone, Copy)]
enum Slot {
    Free,
    Visible(Sort),
    Kept(Sort),
    Projected,
}

struct Scope<'a> {
    symbols: Symbols<'a>,
    slots: Vec<Slot>,
    position: usize,
    // Only the main traversal changes the output role.
    result: (Role, Sort),
    // Each relative path pushes its local roles and pops them on exit.
    locals: Vec<Role>,
}

impl<'a> Scope<'a> {
    fn read(&mut self, role: Role) -> Result<Sort> {
        if let Some(usage) = self.symbols.usage.get_mut(role.0) {
            usage.last_read = self.position;
        }
        match self.slots[role.0] {
            Slot::Kept(sort) | Slot::Visible(sort) => Ok(sort),
            Slot::Free | Slot::Projected => Err(InvalidPlan(
                "a filter references a variable outside its scope. Variables introduced \
                 inside relative paths are local to that path"
                    .into(),
            )),
        }
    }

    fn require(&mut self, role: Role, expected: Sort) -> Result<()> {
        let actual = self.read(role)?;
        if actual != expected {
            return Err(InvalidPlan(format!("expected {expected}, found {actual}")));
        }
        Ok(())
    }

    fn relative_path(&mut self, ops: &'a [Op]) -> Result<()> {
        // Single-hop tests and simple edge counts need no usage table.
        if self.symbols.usage.is_empty() && super::end_after_intermediate(ops).is_some() {
            self.symbols
                .usage
                .resize(self.slots.len(), RoleUsage::default());
        }
        self.apply(ops)
    }

    fn apply(&mut self, ops: &'a [Op]) -> Result<()> {
        for op in ops {
            self.position += 1;
            match *op {
                Op::Bind {
                    role,
                    sort,
                    ref name,
                    ref fields,
                } => {
                    if name.is_empty() || name.contains('.') {
                        return Err(InvalidPlan(format!(
                            "binding name {name:?} must be nonempty and contain no dots"
                        )));
                    }
                    self.output_fields(name, sort, fields)?;
                    if self.symbols.names.insert(name, (role, sort)).is_some() {
                        return Err(InvalidPlan(format!("duplicate binding name {name:?}")));
                    }
                    self.require(role, sort)?;
                    if matches!(self.slots[role.0], Slot::Kept(_)) {
                        return Err(InvalidPlan(format!(
                            "cannot bind {name:?} because this role already has a name"
                        )));
                    }
                    self.slots[role.0] = Slot::Kept(sort);
                }
                Op::Navigate {
                    from,
                    ref step,
                    to,
                    retention,
                } => {
                    let (expected, output) = step.sorts();
                    self.require(from, expected)?;
                    if let Step::Reach(repeat) = step {
                        Self::check_depth(repeat.nesting)?;
                        let base = self.locals.len();
                        self.slots[repeat.input.0] = Slot::Visible(Sort::Object);
                        self.locals.push(repeat.input);
                        self.relative_path(&repeat.body)?;
                        self.require(repeat.end, Sort::Object)?;
                        self.release_locals(base);
                    }
                    if !matches!(self.slots[to.0], Slot::Free) {
                        return Err(InvalidPlan(
                            "a path introduces the same variable twice".into(),
                        ));
                    }
                    self.slots[to.0] = Slot::Visible(output);
                    if let Some(usage) = self.symbols.usage.get_mut(to.0) {
                        usage.defined_at = self.position;
                    }
                    match retention {
                        Retention::Replace => {
                            if !matches!(self.slots[from.0], Slot::Kept(_)) {
                                self.slots[from.0] = Slot::Projected;
                            }
                            self.result = (to, output);
                        }
                        Retention::Extend => self.locals.push(to),
                    }
                }
                Op::Filter(ref predicate) => self.predicate(predicate)?,
            }
        }
        Ok(())
    }

    fn output_fields(&mut self, name: &str, sort: Sort, fields: &[Included]) -> Result<()> {
        let mut names = HashSet::new();
        for field in fields {
            let reserved = match (sort, &field.at) {
                (Sort::Event, None) => matches!(field.name.as_str(), "id" | "activity" | "time"),
                (Sort::Object, Some(at)) => {
                    if let TimeSource::Event(event) = at {
                        self.require(self.symbols.resolve(event)?, Sort::Event)?;
                    }
                    matches!(field.name.as_str(), "id" | "otype")
                }
                _ => return Err(InvalidPlan(format!("invalid attribute request on {sort}"))),
            };
            if reserved || !names.insert(&field.name) {
                return Err(InvalidPlan(format!(
                    "duplicate output column {name}.{}",
                    field.name
                )));
            }
        }
        Ok(())
    }

    fn release_locals(&mut self, base: usize) {
        for role in self.locals.drain(base..) {
            self.slots[role.0] = Slot::Free;
        }
    }

    fn check_depth(depth: usize) -> Result<()> {
        if depth > MAX_PATH_DEPTH {
            return Err(InvalidPlan(format!(
                "relative paths can be nested at most {MAX_PATH_DEPTH} levels deep"
            )));
        }
        Ok(())
    }

    fn predicate(&mut self, predicate: &'a Predicate) -> Result<()> {
        Self::check_depth(predicate.depth())?;
        for term in predicate.terms() {
            if let Term::Test(test) = term {
                self.test(test)?;
            }
        }
        Ok(())
    }

    fn test(&mut self, test: &'a Test) -> Result<()> {
        match test {
            Test::Compare(left, _, right) => {
                let expected = self.scalar(left)?;
                let actual = self.scalar(right)?;
                if expected != actual {
                    return Err(InvalidPlan(format!(
                        "cannot compare {expected} with {actual}"
                    )));
                }
                Ok(())
            }
            Test::IdIn(role, sort, _) => self.require(self.symbols.resolve(role)?, *sort),
            Test::IsNull(expr) => self.scalar(expr).map(|_| ()),
            Test::Cardinality(ops, _) => {
                let base = self.locals.len();
                self.relative_path(ops)?;
                self.release_locals(base);
                Ok(())
            }
        }
    }

    fn scalar(&mut self, expr: &Expr) -> Result<DataType> {
        Ok(match expr {
            Expr::Property(role, property) => {
                match (self.read(self.symbols.resolve(role)?)?, property) {
                    (Sort::Event, Property::Time) => DataType::Time,
                    (Sort::Event, Property::Id(Sort::Event))
                    | (Sort::Object, Property::Id(Sort::Object))
                    | (Sort::Event, Property::Activity)
                    | (Sort::Object, Property::OType)
                    | (Sort::Link | Sort::Relation, Property::Qualifier) => DataType::String,
                    (sort, _) => {
                        return Err(InvalidPlan(format!(
                            "the requested property is unavailable on {sort} records"
                        )));
                    }
                }
            }
            Expr::Attribute(attribute) => match attribute.as_ref() {
                Attribute::Event(role, field) => {
                    self.require(self.symbols.resolve(role)?, Sort::Event)?;
                    field.data_type
                }
                Attribute::Object(role, field, time) => {
                    self.require(self.symbols.resolve(role)?, Sort::Object)?;
                    if let TimeSource::Event(event) = time {
                        self.require(self.symbols.resolve(event)?, Sort::Event)?;
                    }
                    field.data_type
                }
            },
            Expr::String(_) => DataType::String,
            Expr::Time(_) => DataType::Time,
            Expr::Integer(_) => DataType::Integer,
            Expr::Float(_) => DataType::Float,
            Expr::Boolean(_) => DataType::Boolean,
        })
    }
}
