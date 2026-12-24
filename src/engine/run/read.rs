//! Read the properties and attributes of single records.

use super::rows::Rows;
use crate::algebra::{Interval, Key, Log};
use crate::engine::path::{Kind, Property, Row};
use crate::engine::plan::{Attribute, Side, Table, Values};
use crate::{Timestamp, Value};

impl Kind {
    /// All records of this kind.
    pub(super) fn all(self, log: &Log) -> Interval<Row> {
        Interval::first(match self {
            Self::Event => log.events.len(),
            Self::Object => log.objects.len(),
            Self::Link => log.links.len(),
            Self::Relation => log.relations.len(),
        })
    }

    /// Reads a property of a record.
    fn read(self, log: &Log, property: Property, x: Key<Row>) -> Option<Value<'_>> {
        let x = x.pos();
        Some(Value::String(match (self, property) {
            (Self::Event, Property::Id) => log.event_id(Key::at(x)),
            (Self::Event, Property::Activity) => log.activity_name(log.activity(Key::at(x))),
            (Self::Event, Property::Time) => return Some(Value::Time(log.time(Key::at(x)))),
            (Self::Object, Property::Id) => log.object_id(Key::at(x)),
            (Self::Object, Property::OType) => log.otype_name(log.otype(Key::at(x))),
            (Self::Link, Property::Qualifier) => {
                log.qualifier_name(log.link_qualifier(Key::at(x))?)
            }
            (Self::Relation, Property::Qualifier) => {
                log.qualifier_name(log.relation_qualifier(Key::at(x))?)
            }
            _ => unreachable!("a path only reads what its kind of record has"),
        }))
    }
}

impl Attribute {
    pub(super) fn values(&self, log: &Log) -> &Values {
        let values = || Values::new(log, |otype| self.fields.of(otype));
        self.values.get_or_init(values)
    }
}

impl Table {
    pub(super) fn all(&self, log: &Log) -> Interval<Row> {
        match self {
            Self::Records(kind) => kind.all(log),
            Self::Values(attribute) => Interval::first(attribute.values(log).len()),
        }
    }
}

impl<'a> Side<'a> {
    /// Reads this side for one row. The inner `None` is a missing value, the
    /// outer one an attribute that the record cannot have.
    pub(super) fn read(
        &self,
        log: &'a Log,
        rows: &Rows<'_>,
        row: Key<Row>,
    ) -> Option<Option<Value<'a>>> {
        match self {
            Self::Value(value) => Some(Some(*value)),
            Self::Property(depth, table, property) => {
                let x = rows.record(*depth, row);
                Some(match table {
                    Table::Records(kind) => kind.read(log, *property, x),
                    Table::Values(attribute) => {
                        Some(log.object_value(attribute.values(log).get(x)))
                    }
                })
            }
            Self::Event(depth, fields) => {
                let event = rows.record(*depth, row);
                Some(log.event_value(event, fields.of(log.activity(event))?))
            }
            Self::Object(depth, fields, time) => {
                let object = rows.record(*depth, row);
                let field = fields.of(log.otype(object))?;
                let Some(Value::Time(time)) = time.read(log, rows, row)? else {
                    unreachable!("a point in time is never missing")
                };
                Some(log.value_at(object, field, time))
            }
            Self::Shifted(time, by) => Some(time.read(log, rows, row)?.map(|time| match time {
                Value::Time(time) => {
                    let time = time.as_unix_micros().saturating_add(*by);
                    Value::Time(Timestamp::from_unix_micros(time))
                }
                _ => unreachable!("only times can be moved"),
            })),
        }
    }
}
