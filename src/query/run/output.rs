//! Read the columns of a result into an Arrow batch.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, TimestampMicrosecondArray,
};

use super::records;
use super::rows::Rows;
use crate::algebra::{Key, Log};
use crate::query::path::{Kind, Row};
use crate::query::plan::Plan;
use crate::query::{QueryError, RecordBatch};
use crate::{DataType, Timestamp, Value};

/// Runs a query.
pub(crate) fn batch<'a>(plan: &Plan<'a>, log: &'a Log) -> Result<RecordBatch, QueryError> {
    let records = records(plan, log);
    let mut columns: Vec<(String, ArrayRef, bool)> = Vec::new();
    for (i, part) in plan.parts.iter().enumerate() {
        let full = |name: &str| match part.name {
            Some(prefix) => format!("{prefix}.{name}"),
            None => name.to_owned(),
        };
        let arrays = arrays(log, part.kind, &records[i]);
        for (&name, array) in part.kind.columns().iter().zip(arrays) {
            columns.push((full(name), array, name == "qualifier"));
        }
        // An attribute can depend on the time of an earlier record.
        let rows = Rows::Joined(&records[..=i]);
        for column in &part.included {
            let read = |row| column.value.read(log, &rows, row).flatten();
            let values = rows.iter().map(read);
            columns.push((full(column.name), attribute(column.data_type, values), true));
        }
    }
    RecordBatch::try_from_iter_with_nullable(columns).map_err(QueryError::Arrow)
}

/// The arrays for [`Kind::columns`]. Reading each column on its own is faster
/// than asking for one property at a time.
fn arrays(log: &Log, kind: Kind, records: &[Key<Row>]) -> Vec<ArrayRef> {
    match kind {
        Kind::Event => vec![
            text(records, |e| log.event_id(e)),
            text(records, |e| log.activity_name(log.activity(e))),
            times(keys(records).map(|e| Some(log.time(e)))),
        ],
        Kind::Object => vec![
            text(records, |o| log.object_id(o)),
            text(records, |o| log.otype_name(log.otype(o))),
        ],
        Kind::Link => {
            let qualifiers = keys(records).map(|l| log.link_qualifier(l));
            vec![
                text(records, |l| log.event_id(log.event(l))),
                text(records, |l| log.object_id(log.object(l))),
                labels(qualifiers.map(|q| Some(log.qualifier_name(q?)))),
            ]
        }
        Kind::Relation => {
            let qualifiers = keys(records).map(|r| log.relation_qualifier(r));
            vec![
                text(records, |r| log.object_id(log.source(r))),
                text(records, |r| log.object_id(log.target(r))),
                labels(qualifiers.map(|q| Some(log.qualifier_name(q?)))),
            ]
        }
    }
}

/// The records as those of their kind.
fn keys<X>(records: &[Key<Row>]) -> impl Iterator<Item = Key<X>> {
    records.iter().map(|x| Key::at(x.pos()))
}

fn text<'a, X>(records: &[Key<Row>], read: impl Fn(Key<X>) -> &'a str) -> ArrayRef {
    Arc::new(LargeStringArray::from_iter_values(keys(records).map(read)))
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
