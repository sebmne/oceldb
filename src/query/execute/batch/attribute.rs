//! Typed, nullable Arrow columns for attributes selected by a binding.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int64Builder, LargeStringBuilder, TimestampMicrosecondBuilder,
};

use crate::{DataType, Value};

pub(super) enum AttributeColumn {
    Integer(Int64Builder),
    Float(Float64Builder),
    Boolean(BooleanBuilder),
    String(LargeStringBuilder),
    Time(TimestampMicrosecondBuilder),
}

impl AttributeColumn {
    pub(super) fn new(data_type: DataType) -> Self {
        match data_type {
            DataType::Integer => Self::Integer(Int64Builder::new()),
            DataType::Float => Self::Float(Float64Builder::new()),
            DataType::Boolean => Self::Boolean(BooleanBuilder::new()),
            DataType::String => Self::String(LargeStringBuilder::new()),
            DataType::Time => Self::Time(TimestampMicrosecondBuilder::new().with_timezone("UTC")),
        }
    }

    pub(super) fn push(&mut self, value: Option<Value<'_>>) {
        match (self, value) {
            (Self::Integer(b), Some(Value::Integer(v))) => b.append_value(v),
            (Self::Float(b), Some(Value::Float(v))) => b.append_value(v),
            (Self::Boolean(b), Some(Value::Boolean(v))) => b.append_value(v),
            (Self::String(b), Some(Value::String(v))) => b.append_value(v),
            (Self::Time(b), Some(Value::Time(v))) => b.append_value(v.as_unix_micros()),
            (Self::Integer(b), None) => b.append_null(),
            (Self::Float(b), None) => b.append_null(),
            (Self::Boolean(b), None) => b.append_null(),
            (Self::String(b), None) => b.append_null(),
            (Self::Time(b), None) => b.append_null(),
            _ => unreachable!("the planner resolves each column to one OCEL type"),
        }
    }

    pub(super) fn finish(mut self) -> ArrayRef {
        match &mut self {
            Self::Integer(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::String(b) => Arc::new(b.finish()),
            Self::Time(b) => Arc::new(b.finish()),
        }
    }
}
