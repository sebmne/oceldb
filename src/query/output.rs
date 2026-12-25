//! Read the columns of a result into an Arrow batch.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, TimestampMicrosecondArray,
};

use super::{QueryError, RecordBatch};
use crate::engine::Answer;
use crate::expr::language::Kind;
use crate::store::{Row, Store};
use crate::{DataType, Timestamp, Value};

pub(super) fn batch(answer: &Answer<'_>, store: &Store) -> Result<RecordBatch, QueryError> {
    let mut columns: Vec<(String, ArrayRef, bool)> = Vec::new();
    for (i, part) in answer.parts.iter().enumerate() {
        let full = |name: &str| match part.name {
            Some(prefix) => format!("{prefix}.{name}"),
            None => name.to_owned(),
        };
        let arrays = match part.kind {
            Kind::Pair => {
                let records = answer.pairs(i);
                let arrays = records.map(|(kind, records)| arrays(store, kind, &records));
                arrays.concat()
            }
            kind => arrays(store, kind, answer.records(i)),
        };
        for (&name, array) in part.kind.columns().iter().zip(arrays) {
            columns.push((full(name), array, name == "qualifier"));
        }
        for column in &part.included {
            let array = attribute(column.data_type, answer.values(i, column));
            columns.push((full(column.name), array, true));
        }
    }
    Ok(RecordBatch::try_from_iter_with_nullable(columns)?)
}

/// The arrays for [`Kind::columns`]. Reading each column on its own is faster
/// than asking for one property at a time.
fn arrays(store: &Store, kind: Kind, records: &[u32]) -> Vec<ArrayRef> {
    let Store {
        activities,
        otypes,
        qualifiers,
        ..
    } = store;
    let Store {
        events,
        objects,
        links,
        relations,
        ..
    } = store;
    match kind {
        Kind::Event => vec![
            text(records, |e| events.id.get(e)),
            text(records, |e| activities.get(events.activity.get(e))),
            times(rows(records).map(|e| Some(events.time.get(e)))),
        ],
        Kind::Object => vec![
            text(records, |o| objects.id.get(o)),
            text(records, |o| otypes.get(objects.otype.get(o))),
        ],
        Kind::Link => vec![
            text(records, |l| events.id.get(links.event.get(l))),
            text(records, |l| objects.id.get(links.object.get(l))),
            labels(rows(records).map(|l| Some(qualifiers.get(links.qualifier.get(l)?)))),
        ],
        Kind::Pair => unreachable!("a pair has the columns of its records"),
        Kind::Relation => vec![
            text(records, |r| objects.id.get(relations.source.get(r))),
            text(records, |r| objects.id.get(relations.target.get(r))),
            labels(rows(records).map(|r| Some(qualifiers.get(relations.qualifier.get(r)?)))),
        ],
    }
}

/// The records as rows of the table for their kind.
fn rows<R: Row>(records: &[u32]) -> impl Iterator<Item = R> {
    records.iter().map(|&x| R::at(x))
}

fn text<'a, R: Row>(records: &[u32], read: impl Fn(R) -> &'a str) -> ArrayRef {
    Arc::new(LargeStringArray::from_iter_values(rows(records).map(read)))
}

fn labels<'a>(values: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(values.collect::<LargeStringArray>())
}

fn times(values: impl Iterator<Item = Option<Timestamp>>) -> ArrayRef {
    let micros = values.map(|time| Some(time?.as_unix_micros()));
    let times: TimestampMicrosecondArray = micros.collect();
    Arc::new(times.with_timezone("UTC"))
}

/// The values of an attribute, which all have this type.
fn attribute<'a>(data_type: DataType, values: impl Iterator<Item = Option<Value<'a>>>) -> ArrayRef {
    macro_rules! as_type {
        ($type:ident) => {
            values.map(|value| match value? {
                Value::$type(value) => Some(value),
                _ => unreachable!("only declarations of one type are read"),
            })
        };
    }
    match data_type {
        DataType::Integer => Arc::new(as_type!(Integer).collect::<Int64Array>()),
        DataType::Float => Arc::new(as_type!(Float).collect::<Float64Array>()),
        DataType::Boolean => Arc::new(as_type!(Boolean).collect::<BooleanArray>()),
        DataType::String => labels(as_type!(String)),
        DataType::Time => times(as_type!(Time)),
    }
}
