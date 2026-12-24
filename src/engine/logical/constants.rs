//! The constants that a value is compared with.

use rapidhash::RapidHashSet;

use crate::Value;

/// It is faster to look at each constant than to hash the value, unless there
/// are more than this. The lists of the tests are too short for that, so there
/// it is done earlier.
const FEW: usize = if cfg!(test) { 1 } else { 4 };

/// Values of one type.
pub(in crate::engine) enum Constants<'a> {
    Few(Vec<Value<'a>>),
    Many(RapidHashSet<Key<'a>>),
}

impl<'a> Constants<'a> {
    pub(super) fn new(values: Vec<Value<'a>>) -> Self {
        match values.len() <= FEW {
            true => Self::Few(values),
            false => Self::Many(values.into_iter().filter_map(Key::new).collect()),
        }
    }

    /// Whether one of them equals this value, which has the same type.
    #[inline]
    pub(in crate::engine) fn contains(&self, value: Value<'_>) -> bool {
        match self {
            Self::Few(values) => values.contains(&value),
            Self::Many(keys) => Key::new(value).is_some_and(|key| keys.contains(&key)),
        }
    }
}

/// A value that can be hashed. Two values of one type are equal if and only if
/// their keys are.
#[derive(PartialEq, Eq, Hash)]
pub(in crate::engine) enum Key<'a> {
    Bits(u64),
    Text(&'a str),
}

impl<'a> Key<'a> {
    /// NaN has no key, because it equals nothing.
    fn new(value: Value<'a>) -> Option<Self> {
        Some(match value {
            Value::Integer(value) => Self::Bits(value as u64),
            Value::Float(value) if value.is_nan() => return None,
            // The sum turns -0.0 into 0.0, which equals it but has other bits.
            Value::Float(value) => Self::Bits((value + 0.0).to_bits()),
            Value::Boolean(value) => Self::Bits(value.into()),
            Value::Time(value) => Self::Bits(value.as_unix_micros() as u64),
            Value::String(value) => Self::Text(value),
        })
    }
}
