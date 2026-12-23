//! Read scalar operands from the current match without allocating values.

use super::{Cursor, Record};
use crate::query::logical::Role;
use crate::query::logical::expr::{Comparison, Property, TimeSource};
use crate::query::physical::{BoundAttribute, Operand};
use crate::store::Snapshot;
use crate::{Timestamp, Value};

impl BoundAttribute {
    /// The outer option checks whether the owner has a selected declaration.
    /// The inner option distinguishes an unset field from a present value.
    /// Only an unset field makes `is_null()` true.
    pub(super) fn read<'a>(
        &self,
        store: &'a Snapshot,
        get: impl Fn(Role) -> Record,
    ) -> Option<Option<Value<'a>>> {
        match self {
            BoundAttribute::Event(role, fields) => {
                let Record::Event(e) = get(*role) else {
                    unreachable!("validated event role")
                };
                let field = fields[store.activity_of(e).pos() as usize]?;
                Some(store.event_value(field, store.event_rank(e)))
            }
            BoundAttribute::Object(role, fields, at) => {
                let Record::Object(o) = get(*role) else {
                    unreachable!("validated object role")
                };
                let field = fields[store.otype_of(o).pos() as usize]?;
                let time = match at {
                    TimeSource::Literal(t) => t.as_unix_micros(),
                    TimeSource::Event(event) => {
                        let Record::Event(e) = get(*event) else {
                            unreachable!("validated time source")
                        };
                        store.time(e)
                    }
                };
                Some(store.object_value_at(field, store.object_rank(o), time))
            }
        }
    }
}

impl Cursor<'_> {
    pub(super) fn attribute(&self, attr: &BoundAttribute) -> Option<Option<Value<'_>>> {
        attr.read(self.store, |role| self.get(role))
    }

    pub(super) fn read<'a>(&'a self, operand: &'a Operand<'_>) -> Option<Value<'a>> {
        use Property::*;
        let store = self.store;
        Some(match operand {
            Operand::Attribute(attr) => return self.attribute(attr).flatten(),
            Operand::Literal(value) => *value,
            Operand::Property(role, property) => match (self.get(*role), property) {
                (Record::Event(e), Id(_)) => Value::String(store.event_id(e)),
                (Record::Event(e), Activity) => {
                    Value::String(store.activity_name(store.activity_of(e)))
                }
                (Record::Event(e), Time) => Value::Time(Timestamp::from_unix_micros(store.time(e))),
                (Record::Object(o), Id(_)) => Value::String(store.object_id(o)),
                (Record::Object(o), OType) => Value::String(store.otype_name(store.otype_of(o))),
                (Record::Link(l, ..), Qualifier) => Value::String(store.link_qualifier(l)?),
                (Record::Relation(r, ..), Qualifier) => Value::String(store.relation_qualifier(r)?),
                _ => unreachable!("validated property"),
            },
        })
    }
}

impl Comparison {
    pub(super) fn test(self, left: Value<'_>, right: Value<'_>) -> bool {
        if self == Self::Eq {
            return left == right;
        }
        let order = match (left, right) {
            (Value::Integer(a), Value::Integer(b)) => a.partial_cmp(&b),
            (Value::Float(a), Value::Float(b)) => a.partial_cmp(&b),
            (Value::Time(a), Value::Time(b)) => a.partial_cmp(&b),
            _ => unreachable!("validated ordered operands"),
        };
        // NaN is present, but neither less than nor equal to any number.
        order.is_some_and(|o| o.is_lt() || (self == Self::Le && o.is_eq()))
    }
}
