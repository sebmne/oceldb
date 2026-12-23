//! Resolve attribute names once per plan, independently of scan rewrites.

use std::collections::HashMap;

use super::Planner;
use crate::query::QueryError;
use crate::query::logical::expr::{Attribute, Expr, RoleRef, TimeSource};
use crate::query::logical::{Included, Role};
use crate::query::physical::{BoundAttribute, FieldMap, Operand, OutputField};
use crate::store::{FE, FO, Key, Keys, Owner, Snapshot};
use crate::{DataType, Value};

// The expected Rust type of a comparison cannot narrow a bare name.
// Only an explicit selector changes the catalogue lookup.
type Cache<'a, F> = HashMap<(&'a str, Option<DataType>), (DataType, FieldMap<F>)>;

#[derive(Default)]
pub(super) struct Bindings<'a> {
    events: Cache<'a, FE>,
    objects: Cache<'a, FO>,
}

impl<'a> Planner<'a> {
    pub(super) fn operand(&mut self, expr: &'a Expr) -> Result<Operand<'a>, QueryError> {
        Ok(match expr {
            Expr::Attribute(attr) => Operand::Attribute(self.attribute(attr)?),
            Expr::Property(role, property) => {
                Operand::Property(self.symbols.resolve(role)?, *property)
            }
            Expr::Time(t) => Operand::Literal(Value::Time(*t)),
            Expr::String(s) => Operand::Literal(Value::String(s)),
            Expr::Float(n) => Operand::Literal(Value::Float(*n)),
            Expr::Integer(n) => Operand::Literal(Value::Integer(*n)),
            Expr::Boolean(b) => Operand::Literal(Value::Boolean(*b)),
        })
    }

    pub(super) fn attribute(
        &mut self,
        attr: &'a Attribute,
    ) -> Result<Box<BoundAttribute>, QueryError> {
        let (role, field, at) = match attr {
            Attribute::Event(role, field) => (role, field, None),
            Attribute::Object(role, field, at) => (role, field, Some(at)),
        };
        let (ty, attribute) = self.resolve_attribute(
            self.symbols.resolve(role)?,
            &field.name,
            field.explicit.then_some(field.data_type),
            at,
        )?;
        if ty != field.data_type {
            return Err(QueryError::FieldTypeMismatch {
                name: field.name.clone(),
                expected: field.data_type,
            });
        }
        Ok(Box::new(attribute))
    }

    pub(super) fn output_field(
        &mut self,
        role: Role,
        field: &'a Included,
    ) -> Result<OutputField<'a>, QueryError> {
        let (data_type, attribute) =
            self.resolve_attribute(role, &field.name, field.data_type, field.at.as_ref())?;
        Ok(OutputField {
            name: &field.name,
            data_type,
            attribute,
        })
    }

    fn resolve_attribute(
        &mut self,
        role: Role,
        name: &'a str,
        selected: Option<DataType>,
        at: Option<&TimeSource<RoleRef>>,
    ) -> Result<(DataType, BoundAttribute), QueryError> {
        let store = self.store;
        if let Some(at) = at {
            let time = match at {
                TimeSource::Literal(t) => TimeSource::Literal(*t),
                TimeSource::Event(event) => TimeSource::Event(self.symbols.resolve(event)?),
            };
            let (ty, fields) = resolve(
                store,
                name,
                selected,
                &mut self.fields.objects,
                store.otypes(),
                Snapshot::object_field_type,
            )?;
            Ok((ty, BoundAttribute::Object(role, fields, time)))
        } else {
            let (ty, fields) = resolve(
                store,
                name,
                selected,
                &mut self.fields.events,
                store.activities(),
                Snapshot::event_field_type,
            )?;
            Ok((ty, BoundAttribute::Event(role, fields)))
        }
    }
}

/// A name is ambiguous as soon as two owners disagree, even if a filter
/// excludes one of them. Only an explicit selector may skip other types.
fn resolve<'a, X: Owner>(
    store: &Snapshot,
    name: &'a str,
    selected: Option<DataType>,
    cache: &mut Cache<'a, X::Field>,
    owners: Keys<'_, X>,
    data_type: fn(&Snapshot, Key<X::Field>) -> DataType,
) -> Result<(DataType, FieldMap<X::Field>), QueryError> {
    if let Some(resolved) = cache.get(&(name, selected)) {
        return Ok(resolved.clone());
    }
    let mut keys = vec![None; owners.len()];
    let mut declared = None;
    let mut matched = None;
    for owner in owners {
        let Some(key) = X::field_named(store, owner, name) else {
            continue;
        };
        let ty = data_type(store, key);
        if selected.is_none() && declared.is_some_and(|prev| prev != ty) {
            return Err(QueryError::AmbiguousField(name.to_owned()));
        }
        declared = Some(ty);
        if selected.is_none_or(|expected| expected == ty) {
            keys[owner.pos() as usize] = Some(key);
            matched = Some(ty);
        }
    }
    let ty = match (matched, selected, declared) {
        (Some(ty), _, _) => ty,
        (None, Some(expected), Some(_)) => {
            return Err(QueryError::FieldTypeMismatch {
                name: name.to_owned(),
                expected,
            });
        }
        _ => return Err(QueryError::UnknownField(name.to_owned())),
    };
    let resolved = (ty, FieldMap::from(keys));
    cache.insert((name, selected), resolved.clone());
    Ok(resolved)
}
