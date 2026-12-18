//! Fixed-width records and sort keys used between build passes.
//!
//! Strings live in the heap. Rows hold [`Str`] references and explicit padding
//! so they can be written as plain bytes. Run files are private to a build.
//! The final store has a separate, column-oriented layout.
//!
//! Keys retain the original sequence where ties have semantic meaning.
//! After assigning final positions, reverse indexes use those positions to
//! preserve the traversal order of the forward edges.

use bytemuck::{Pod, Zeroable};

use super::external::{Row, Str};
use crate::DataType;
use crate::Value;
use crate::store::attrs::encode;

/// A value: its data type, and its bits or its text.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Val {
    pub(crate) bits: u64,
    pub(crate) text: Str,
    pub(crate) data_type: u32,
    pub(crate) _pad: u32,
}

impl Val {
    /// Encodes scalar bits losslessly. For strings the caller supplies the heap reference.
    pub(crate) fn new(value: Value<'_>, text: Str) -> Self {
        let (bits, data_type) = match value {
            Value::Integer(v) => (v as u64, DataType::Integer),
            Value::Float(v) => (v.to_bits(), DataType::Float),
            Value::Boolean(v) => (u64::from(v), DataType::Boolean),
            Value::String(_) => (0, DataType::String),
            Value::Time(v) => (v.as_unix_micros() as u64, DataType::Time),
        };
        Self {
            bits,
            text,
            data_type: u32::from(encode(data_type)),
            _pad: 0,
        }
    }

    /// Recovers the type tag written by [`Self::new`].
    pub(crate) fn data_type(&self) -> DataType {
        crate::store::attrs::ALL[self.data_type as usize]
    }
}

/// An event as given.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct EventIn {
    pub(crate) time: i64,
    pub(crate) seq: u64,
    pub(crate) id: Str,
    pub(crate) activity: u32,
    pub(crate) _pad: u32,
}

impl Row for EventIn {
    type Key = (i64, u64);
    #[inline(always)]
    fn key(&self) -> (i64, u64) {
        (self.time, self.seq)
    }
}

/// An object as given.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct ObjectIn {
    pub(crate) seq: u64,
    pub(crate) id: Str,
    pub(crate) otype: u32,
    pub(crate) _pad: u32,
}

impl Row for ObjectIn {
    type Key = (u32, u64);
    #[inline(always)]
    fn key(&self) -> (u32, u64) {
        (self.otype, self.seq)
    }
}

/// An ID with what references to it need: its position, its activity or
/// type, and its rank there.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct IdRow {
    pub(crate) id: Str,
    pub(crate) pos: u32,
    pub(crate) owner: u32,
    pub(crate) rank: u32,
    pub(crate) _pad: u32,
}

impl IdRow {
    /// Joins a hashed ID to its global position, owner and position within that owner.
    pub(crate) fn new(id: Str, pos: u32, owner: u32, rank: u32) -> Self {
        Self {
            id,
            pos,
            owner,
            rank,
            _pad: 0,
        }
    }
}

impl Row for IdRow {
    type Key = (u64, u32);
    #[inline(always)]
    fn key(&self) -> (u64, u32) {
        (self.id.hash, self.pos)
    }
}

/// A link or relation as given: two IDs and a qualifier.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct EdgeIn {
    pub(crate) seq: u64,
    pub(crate) from: Str,
    pub(crate) to: Str,
    pub(crate) qualifier: u32,
    pub(crate) _pad: u32,
}

impl Row for EdgeIn {
    type Key = (u64, u64);
    #[inline(always)]
    fn key(&self) -> (u64, u64) {
        (self.from.hash, self.seq)
    }
}

/// An edge with its first end resolved.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct EdgeHalf {
    pub(crate) seq: u64,
    pub(crate) to: Str,
    pub(crate) from: u32,
    pub(crate) qualifier: u32,
}

impl Row for EdgeHalf {
    type Key = (u64, u64);
    #[inline(always)]
    fn key(&self) -> (u64, u64) {
        (self.to.hash, self.seq)
    }
}

/// An edge with both ends resolved.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Edge {
    pub(crate) seq: u64,
    pub(crate) from: u32,
    pub(crate) to: u32,
    pub(crate) qualifier: u32,
    pub(crate) _pad: u32,
}

impl Row for Edge {
    type Key = (u32, u64);
    #[inline(always)]
    fn key(&self) -> (u32, u64) {
        (self.from, self.seq)
    }
}

/// An edge seen from its second end: (to, edge, from).
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Back {
    pub(crate) to: u32,
    pub(crate) edge: u32,
    pub(crate) from: u32,
    pub(crate) _pad: u32,
}

impl Row for Back {
    type Key = (u32, u32);
    #[inline(always)]
    fn key(&self) -> (u32, u32) {
        (self.to, self.edge)
    }
}

/// A pair (x, y) for the fibres of a function, in order of (y, x).
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Pair {
    pub(crate) y: u32,
    pub(crate) x: u32,
}

impl Row for Pair {
    type Key = (u32, u32);
    #[inline(always)]
    fn key(&self) -> (u32, u32) {
        (self.y, self.x)
    }
}

/// An event value as given.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct EventValueIn {
    pub(crate) seq: u64,
    pub(crate) event: Str,
    pub(crate) value: Val,
    /// The field's name, in the builder's catalog of field names.
    pub(crate) name: u32,
    pub(crate) _pad: u32,
}

impl Row for EventValueIn {
    type Key = (u64, u64);
    #[inline(always)]
    fn key(&self) -> (u64, u64) {
        (self.event.hash, self.seq)
    }
}

/// An event value in its slot.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct EventSlot {
    pub(crate) slot: u32,
    pub(crate) data_type: u32,
    pub(crate) seq: u64,
    /// For the error message on a second value for the slot.
    pub(crate) event: Str,
    pub(crate) name: u32,
    pub(crate) _pad: u32,
    pub(crate) value: Val,
}

impl Row for EventSlot {
    type Key = (u32, u32, u64);
    #[inline(always)]
    fn key(&self) -> (u32, u32, u64) {
        (self.data_type, self.slot, self.seq)
    }
}

/// An object value as given.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct ObjectValueIn {
    pub(crate) seq: u64,
    pub(crate) at: i64,
    pub(crate) object: Str,
    pub(crate) value: Val,
    pub(crate) name: u32,
    /// 0 for an initial value, 1 for a dated one.
    pub(crate) dated: u32,
}

impl Row for ObjectValueIn {
    type Key = (u64, u64);
    #[inline(always)]
    fn key(&self) -> (u64, u64) {
        (self.object.hash, self.seq)
    }
}

/// An entry of H, in its sort order (field, rank, dated, at, seq).
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Entry {
    pub(crate) field: u32,
    pub(crate) rank: u32,
    pub(crate) dated: u32,
    pub(crate) _pad: u32,
    pub(crate) at: i64,
    pub(crate) seq: u64,
    pub(crate) value: Val,
}

impl Row for Entry {
    type Key = (u32, u32, u32, i64, u64);
    #[inline(always)]
    fn key(&self) -> (u32, u32, u32, i64, u64) {
        (self.field, self.rank, self.dated, self.at, self.seq)
    }
}

/// The bounds of one (field, object) history in H.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub(crate) struct Span {
    pub(crate) field: u32,
    pub(crate) rank: u32,
    pub(crate) start: u32,
    pub(crate) dated: u32,
    pub(crate) end: u32,
}

// Not sorted, only written and read back.
impl Row for Span {
    type Key = ();
    fn key(&self) {}
}
