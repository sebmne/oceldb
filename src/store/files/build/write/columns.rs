//! [`Columns`]: the five typed value columns of `event_values/` or
//! `object_values/`.

use std::io;
use std::path::Path;

use super::super::external::Frozen;
use super::super::rows::Val;
use super::out::{BitsOut, ColumnOut, StrOut};
use crate::DataType;

/// The number of data types.
pub(super) const TYPES: usize = DataType::ALL.len();

/// The value columns of one directory, one per data type, each with a
/// presence bitmap. Slots of one type are written in increasing order;
/// skipped slots are written as absent.
pub(super) struct Columns {
    integer: ColumnOut<i64>,
    float: ColumnOut<f64>,
    boolean: ColumnOut<u8>,
    string: StrOut,
    time: ColumnOut<i64>,
    present: Vec<BitsOut>,
    /// Slots written so far, per type.
    next: [u32; TYPES],
}

impl Columns {
    /// Opens the typed value streams and their presence bitmaps in a fresh directory.
    pub(super) fn create(dir: &Path) -> io::Result<Self> {
        let present = DataType::ALL
            .iter()
            .map(|t| BitsOut::create(&dir.join(format!("{t}.present"))))
            .collect::<io::Result<_>>()?;
        Ok(Self {
            integer: ColumnOut::create(&dir.join("integer"))?,
            float: ColumnOut::create(&dir.join("float"))?,
            boolean: ColumnOut::create(&dir.join("boolean"))?,
            string: StrOut::create(dir, "string")?,
            time: ColumnOut::create(&dir.join("time"))?,
            present,
            next: [0; TYPES],
        })
    }

    /// Writes `value` to `slot` of type `t`.
    pub(super) fn set(
        &mut self,
        t: usize,
        slot: u32,
        value: &Val,
        text: &Frozen,
    ) -> io::Result<()> {
        self.skip_to(t, slot)?;
        match t {
            0 => self.integer.push(value.bits as i64)?,
            1 => self.float.push(f64::from_bits(value.bits))?,
            2 => self.boolean.push(value.bits as u8)?,
            3 => self.string.push(text.bytes(value.text))?,
            _ => self.time.push(value.bits as i64)?,
        }
        self.present[t].push(true)?;
        self.next[t] += 1;
        Ok(())
    }

    /// Writes the remaining slots, up to `slots` per type, as absent.
    pub(super) fn finish(mut self, slots: [u32; TYPES]) -> io::Result<()> {
        for (t, &n) in slots.iter().enumerate() {
            self.skip_to(t, n)?;
        }
        self.integer.finish()?;
        self.float.finish()?;
        self.boolean.finish()?;
        self.string.finish()?;
        self.time.finish()?;
        for p in self.present {
            p.finish()?;
        }
        Ok(())
    }

    /// Writes absent slots of type `t` up to `slot`.
    fn skip_to(&mut self, t: usize, slot: u32) -> io::Result<()> {
        while self.next[t] < slot {
            match t {
                0 => self.integer.push(0)?,
                1 => self.float.push(0.0)?,
                2 => self.boolean.push(0)?,
                3 => self.string.push(b"")?,
                _ => self.time.push(0)?,
            }
            self.present[t].push(false)?;
            self.next[t] += 1;
        }
        Ok(())
    }
}
