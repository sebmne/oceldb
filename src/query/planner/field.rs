//! Resolve attribute names once per plan, independently of scan rewrites.

use std::collections::HashMap;

use super::Planner;
use crate::query::QueryError;
use crate::query::logical::expr::{Attribute, Expr, Field, TimeSource};
use crate::query::physical::{BoundAttribute, FieldMap, Operand};
use crate::store::{FE, FO, Key, Keys, Owner, Snapshot};
use crate::{DataType, Value};

#[derive(Default)]
pub(super) struct Bindings<'a> {
    events: HashMap<&'a Field, FieldMap<FE>>,
    objects: HashMap<&'a Field, FieldMap<FO>>,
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
        let store = self.store;
        Ok(Box::new(match attr {
            Attribute::Event(role, field) => BoundAttribute::Event(
                self.symbols.resolve(role)?,
                resolve(
                    store,
                    field,
                    &mut self.fields.events,
                    store.activities(),
                    Snapshot::event_field_type,
                )?,
            ),
            Attribute::Object(role, field, at) => BoundAttribute::Object(
                self.symbols.resolve(role)?,
                resolve(
                    store,
                    field,
                    &mut self.fields.objects,
                    store.otypes(),
                    Snapshot::object_field_type,
                )?,
                match at {
                    TimeSource::Literal(t) => TimeSource::Literal(*t),
                    TimeSource::Event(event) => TimeSource::Event(self.symbols.resolve(event)?),
                },
            ),
        }))
    }
}

/// A name is ambiguous as soon as two owners disagree, even if a filter
/// excludes one of them. Only an explicit selector may skip other types.
fn resolve<'a, X: Owner>(
    store: &Snapshot,
    field: &'a Field,
    cache: &mut HashMap<&'a Field, FieldMap<X::Field>>,
    owners: Keys<'_, X>,
    data_type: fn(&Snapshot, Key<X::Field>) -> DataType,
) -> Result<FieldMap<X::Field>, QueryError> {
    if let Some(keys) = cache.get(field) {
        return Ok(keys.clone());
    }
    let mut keys = vec![None; owners.len()];
    let mut declared = None;
    let mut matched = false;
    for owner in owners {
        let Some(key) = X::field_named(store, owner, &field.name) else {
            continue;
        };
        let ty = data_type(store, key);
        if !field.explicit && declared.is_some_and(|prev| prev != ty) {
            return Err(QueryError::AmbiguousField(field.name.clone()));
        }
        declared = Some(ty);
        if ty == field.data_type {
            keys[owner.pos() as usize] = Some(key);
            matched = true;
        }
    }
    if declared.is_none() {
        return Err(QueryError::UnknownField(field.name.clone()));
    }
    if !matched {
        return Err(QueryError::FieldTypeMismatch {
            name: field.name.clone(),
            expected: field.data_type,
        });
    }
    let keys = FieldMap::from(keys);
    cache.insert(field, keys.clone());
    Ok(keys)
}
