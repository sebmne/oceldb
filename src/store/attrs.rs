//! Read field declarations and typed value columns for events and objects.
//!
//! An event field reserves one slot per event of its activity. The slot is
//! the field's starting offset plus the event's rank within that activity.
//! A presence bit distinguishes an unset slot from a stored zero or empty
//! string. Object assignments instead occupy consecutive slots in history
//! order. [`super::read`] translates a history position to a typed slot.

use std::io;
use std::path::Path;

use super::column::{Column, Strings, invalid};
use super::fibre::Fibres;
use crate::{DataType, Timestamp, Value};

/// A set of fields: F_E or F_O. Sorted by owner, then declaration order.
pub(crate) struct Fields {
    pub(crate) name: Strings,
    /// owner: F → A (or T)
    pub(crate) owner: Column<u32>,
    /// type: F → DataType, as [`encode`]d.
    pub(crate) data_type: Column<u8>,
}

impl Fields {
    /// Writes parallel field names, owner positions and type tags in stored order.
    pub(crate) fn write(dir: &Path, names: &[&str], owner: &[u32], types: &[u8]) -> io::Result<()> {
        Strings::write(dir, "name", names.iter().copied())?;
        Column::write(&dir.join("owner"), owner)?;
        Column::write(&dir.join("type"), types)
    }

    /// Opens the declaration columns and validates their lengths and type tags.
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        let fields = Self {
            name: Strings::open(dir, "name")?,
            owner: Column::open(&dir.join("owner"))?,
            data_type: Column::open(&dir.join("type"))?,
        };
        let n = fields.name.len();
        if fields.owner.len() != n || fields.data_type.len() != n {
            return Err(invalid(dir, "columns of different lengths"));
        }
        if fields.data_type.as_slice().iter().any(|&t| t >= TYPES) {
            return Err(invalid(dir, "unknown data type"));
        }
        Ok(fields)
    }

    /// Checks that names are unique within each owner, given the owner
    /// fibres (already checked against `owner`).
    pub(crate) fn check_names(&self, fibres: &Fibres, owners: usize, dir: &Path) -> io::Result<()> {
        for owner in 0..owners as u32 {
            let names: Vec<&str> = fibres
                .get::<()>(owner)
                .map(|f| self.name.get(f.pos()))
                .collect();
            for (i, a) in names.iter().enumerate() {
                if names[..i].contains(a) {
                    return Err(invalid(dir, "a field name occurs twice on one owner"));
                }
            }
        }
        Ok(())
    }

    /// Decodes a declaration's stored type tag after validation at open.
    pub(crate) fn data_type(&self, field: u32) -> DataType {
        decode(self.data_type.get(field))
    }
}

/// Values of one kind of record, one column per data type.
pub(crate) struct Values {
    integer: Column<i64>,
    float: Column<f64>,
    boolean: Column<u8>,
    string: Strings,
    time: Column<i64>,
    /// One presence bitmap per data type, indexed like its column.
    present: [Column<u64>; TYPES as usize],
}

impl Values {
    /// Checks that each typed column has exactly one bitmap word per 64 slots, rounded up.
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        let present = |t: DataType| Column::open(&dir.join(format!("{}.present", file(t))));
        let values = Self {
            integer: Column::open(&dir.join("integer"))?,
            float: Column::open(&dir.join("float"))?,
            boolean: Column::open(&dir.join("boolean"))?,
            string: Strings::open(dir, "string")?,
            time: Column::open(&dir.join("time"))?,
            present: [
                present(DataType::Integer)?,
                present(DataType::Float)?,
                present(DataType::Boolean)?,
                present(DataType::String)?,
                present(DataType::Time)?,
            ],
        };
        let lens = [
            values.integer.len(),
            values.float.len(),
            values.boolean.len(),
            values.string.len(),
            values.time.len(),
        ];
        for (len, present) in lens.iter().zip(&values.present) {
            if present.len() != len.div_ceil(64) {
                return Err(invalid(dir, "presence bitmap of wrong length"));
            }
        }
        Ok(values)
    }

    /// The number of slots in the column for `data_type`.
    pub(crate) fn len(&self, data_type: DataType) -> usize {
        match data_type {
            DataType::Integer => self.integer.len(),
            DataType::Float => self.float.len(),
            DataType::Boolean => self.boolean.len(),
            DataType::String => self.string.len(),
            DataType::Time => self.time.len(),
        }
    }

    /// The value in `slot` of the column for `data_type`, if set.
    #[inline]
    pub(crate) fn get(&self, data_type: DataType, slot: u32) -> Option<Value<'_>> {
        let words = self.present[encode(data_type) as usize].as_slice();
        if words[slot as usize / 64] >> (slot % 64) & 1 == 0 {
            return None;
        }
        Some(self.read(data_type, slot))
    }

    /// The value in `slot`, for columns where every slot is set.
    #[inline]
    pub(crate) fn read(&self, data_type: DataType, slot: u32) -> Value<'_> {
        match data_type {
            DataType::Integer => Value::Integer(self.integer.get(slot)),
            DataType::Float => Value::Float(self.float.get(slot)),
            DataType::Boolean => Value::Boolean(self.boolean.get(slot) != 0),
            DataType::String => Value::String(self.string.get(slot)),
            DataType::Time => Value::Time(Timestamp::from_unix_micros(self.time.get(slot))),
        }
    }
}

/// Number of typed streams in each value directory.
pub(crate) const TYPES: u8 = 5;
/// Data types in wire-tag order. Keep this table synchronized with [`encode`].
pub(crate) const ALL: [DataType; TYPES as usize] = [
    DataType::Integer,
    DataType::Float,
    DataType::Boolean,
    DataType::String,
    DataType::Time,
];

/// Maps a data type to its persisted byte tag and column index.
pub(crate) fn encode(t: DataType) -> u8 {
    match t {
        DataType::Integer => 0,
        DataType::Float => 1,
        DataType::Boolean => 2,
        DataType::String => 3,
        DataType::Time => 4,
    }
}

/// Converts a previously checked tag to its declared type.
fn decode(t: u8) -> DataType {
    ALL[t as usize]
}

/// Returns the basename shared by a value stream and its presence bitmap.
pub(crate) fn file(t: DataType) -> &'static str {
    match t {
        DataType::Integer => "integer",
        DataType::Float => "float",
        DataType::Boolean => "boolean",
        DataType::String => "string",
        DataType::Time => "time",
    }
}
