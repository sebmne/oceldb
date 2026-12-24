//! The columns that hold attribute values, one for each data type.

use std::io;
use std::path::Path;

use super::column::{Column, Strings, invalid};
use crate::{DataType, Timestamp, Value};

/// Values of all types. A place in one of the columns is called a slot.
pub(crate) struct Values {
    integer: Column<i64>,
    float: Column<f64>,
    boolean: Column<u8>,
    string: Strings,
    time: Column<i64>,
    /// One bit for each slot that has a value, by data type.
    present: Vec<Column<u64>>,
}

impl Values {
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        let present = |t: DataType| Column::open(&dir.join(format!("{t}.present")));
        let values = Self {
            integer: Column::open(&dir.join("integer"))?,
            float: Column::open(&dir.join("float"))?,
            boolean: Column::open(&dir.join("boolean"))?,
            string: Strings::open(dir, "string")?,
            time: Column::open(&dir.join("time"))?,
            present: DataType::ALL
                .into_iter()
                .map(present)
                .collect::<Result<_, _>>()?,
        };
        let fits = |t: DataType| values.present[t as usize].len() == values.len(t).div_ceil(64);
        match DataType::ALL.into_iter().all(fits) {
            true => Ok(values),
            false => Err(invalid(dir, "presence bitmap of wrong length")),
        }
    }

    /// The number of slots for this type.
    pub(crate) fn len(&self, t: DataType) -> usize {
        match t {
            DataType::Integer => self.integer.len(),
            DataType::Float => self.float.len(),
            DataType::Boolean => self.boolean.len(),
            DataType::String => self.string.len(),
            DataType::Time => self.time.len(),
        }
    }

    /// The value in a slot, if there is one.
    #[inline]
    pub(crate) fn get(&self, t: DataType, slot: u32) -> Option<Value<'_>> {
        let words = self.present[t as usize].as_slice();
        let is_set = words[slot as usize / 64] >> (slot % 64) & 1 == 1;
        is_set.then(|| self.read(t, slot))
    }

    /// The value in a slot that is known to have one.
    #[inline]
    pub(crate) fn read(&self, t: DataType, slot: u32) -> Value<'_> {
        match t {
            DataType::Integer => Value::Integer(self.integer.get(slot)),
            DataType::Float => Value::Float(self.float.get(slot)),
            DataType::Boolean => Value::Boolean(self.boolean.get(slot) != 0),
            DataType::String => Value::String(self.string.get(slot)),
            DataType::Time => Value::Time(Timestamp::from_unix_micros(self.time.get(slot))),
        }
    }
}
