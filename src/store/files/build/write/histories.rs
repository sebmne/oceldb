//! Write object histories and their lookup ranges in the fourth builder pass.
//!
//! Sorting by field and object rank keeps each history contiguous. Within
//! it, assignments are sorted by time and then by input order. The shift in
//! `object_fields/shift` translates the global history index to a slot in
//! the corresponding typed column.
//!
//! A field has a start for every object of its type if at least half of
//! them have a history for that field. Otherwise an occupancy bitmap maps
//! object ranks to the smaller table of nonempty histories.

use std::fs;
use std::io;
use std::path::PathBuf;

use super::super::BuildError;
use super::super::catalog::{Catalog, FieldDecls};
use super::super::external::{Frozen, Run, Sorter};
use super::super::findings::{Dangling, id_at};
use super::super::rows::{Entry, ObjectValueIn, Span, Val};
use super::Pass;
use super::catalogs::mkdir;
use super::columns::{Columns, TYPES};
use super::join::join;
use super::out::{ColumnOut, MonotoneOut, write_column};
use super::records::Records;
use crate::store::column::NONE;
use crate::{DataType, Timestamp};

/// Spans read from their spill file at a time.
const ROWS: usize = 4096;

/// Writes assignments in history order, then indexes the resulting ranges.
///
/// The first traversal counts occupied objects per field. Only then can
/// the writer choose a dense or sparse index without buffering all rows.
pub(super) fn write(
    pass: &mut Pass<'_>,
    values: Sorter<ObjectValueIn>,
    objects: &Records,
    fields: &FieldDecls,
    names: &Catalog,
) -> Result<(), BuildError> {
    let (order, stored) = fields.order();
    let entries = resolve(pass, values, objects, fields, names, &stored)?;
    let types: Vec<usize> = order
        .iter()
        .map(|&i| fields.data_type[i] as usize)
        .collect();
    // The first object of the type that declares each field.
    let first_object: Vec<u32> = order
        .iter()
        .map(|&i| objects.per_owner[..fields.owner[i] as usize].iter().sum())
        .collect();
    let dir = pass.dir.to_owned();
    let describe = |e: &Entry| {
        let f = e.field as usize;
        let object = id_at(&dir, "objects", first_object[f] + e.rank);
        let at = match e.at {
            i64::MIN => String::from("initial"),
            _ => Timestamp::from_unix_micros(e.at).to_string(),
        };
        format!("object {object:?}, {:?} at {at}", fields.name[order[f]])
    };
    let h = write_entries(pass, entries, &types, &first_object, &describe)?;
    let objects_of: Vec<u32> = order
        .iter()
        .map(|&i| objects.per_owner[fields.owner[i] as usize])
        .collect();
    let places = write_starts(pass, &h, &objects_of)?;
    fs::remove_file(&h.spans)?;

    let f = pass.dir.join("object_fields");
    let shift: Vec<u32> = (0..order.len())
        .map(|f| h.value_start[f].wrapping_sub(h.first_entry[f]))
        .collect();
    write_column(&f.join("shift"), &shift)?;
    write_column(&f.join("words"), &places.words)?;
    write_column(&f.join("base"), &places.base)?;
    Ok(())
}

/// Resolves each value's object and field, checks its type, and returns
/// the entries of H in order.
fn resolve(
    pass: &mut Pass<'_>,
    values: Sorter<ObjectValueIn>,
    objects: &Records,
    fields: &FieldDecls,
    names: &Catalog,
    stored: &[u32],
) -> Result<Sorter<Entry>, BuildError> {
    let text = pass.text;
    let mut entries = pass.sorter::<Entry>("h");
    let mut dangling = Dangling::new(pass.skip_invalid);
    let spill = &mut *pass.spill;
    join(
        values.finish(spill)?,
        |r| r.object,
        &objects.table,
        text,
        |r, id| {
            let name = &names.names[r.name as usize];
            let Some(id) = id else {
                let object = text.get(r.object);
                return dangling.add(r.seq, object.clone(), || {
                    format!("value of object {object:?} for {name:?}")
                });
            };
            let decl = fields
                .get(id.owner, name)
                .ok_or_else(|| BuildError::UnknownField(name.clone()))?;
            if r.value.data_type() != fields.data_type[decl] {
                return Err(BuildError::TypeMismatch(name.clone()));
            }
            let row = Entry {
                field: stored[decl],
                rank: id.rank,
                at: r.at,
                seq: r.seq,
                value: r.value,
            };
            Ok(entries.push(row, spill)?)
        },
    )?;
    dangling.report(&mut pass.found.dangling);
    Ok(entries)
}

/// Whether two values of one field are equal: strings by their bytes,
/// everything else by its bits.
fn same_value(a: &Val, b: &Val, text: &Frozen) -> bool {
    if a.data_type == DataType::String as u32 {
        text.bytes(a.text) == text.bytes(b.text)
    } else {
        a.bits == b.bits
    }
}

/// What writing H leaves for the starts of its histories.
struct Written {
    /// The start of every (field, object) with a history, in order, in a
    /// spill file.
    spans: PathBuf,
    /// Entries in H.
    len: u32,
    /// Per field: the number of objects with a history of it.
    filled: Vec<u32>,
    /// Per field: its first entry in H and its first slot in its column.
    first_entry: Vec<u32>,
    value_start: Vec<u32>,
}

/// Writes H with its functions and values, and the start of the history of
/// each (field, object). `types` is each field's data type.
fn write_entries(
    pass: &mut Pass<'_>,
    entries: Sorter<Entry>,
    types: &[usize],
    first_object: &[u32],
    describe: &dyn Fn(&Entry) -> String,
) -> Result<Written, BuildError> {
    let n = types.len();
    let v = mkdir(pass.dir, "object_values")?;
    let mut columns = Columns::create(&v)?;
    let mut object = ColumnOut::<u32>::create(&v.join("object"))?;
    let mut field = MonotoneOut::create(&v.join("field"), n as u32)?;
    let mut at = ColumnOut::<i64>::create(&v.join("at"))?;
    let spans_path = pass.spill.path("spans")?;
    let mut spans = ColumnOut::<Span>::create(&spans_path)?;
    let mut filled = vec![0u32; n];
    let mut slots = [0u32; TYPES];
    let mut first_entry = vec![0u32; n];
    let mut value_start = vec![0u32; n];
    // Fields before this one have their starts set.
    let mut next_field = 0usize;
    let mut h = 0u32;
    // The entry before, to find where a history starts and two values at
    // one time.
    let mut before: Option<Entry> = None;

    let mut rows = entries.finish(pass.spill)?;
    while let Some(r) = rows.next_row()? {
        while next_field <= r.field as usize {
            first_entry[next_field] = h;
            value_start[next_field] = slots[types[next_field]];
            next_field += 1;
        }
        let f = r.field as usize;
        match before.filter(|b| (b.field, b.rank) == (r.field, r.rank)) {
            None => {
                filled[f] += 1;
                spans.push(Span {
                    field: r.field,
                    rank: r.rank,
                    start: h,
                })?;
            }
            Some(b) if b.at == r.at && !same_value(&b.value, &r.value, pass.text) => {
                pass.found.conflicts.add(|| describe(&r));
            }
            Some(_) => {}
        }
        before = Some(r);
        let t = types[f];
        columns.set(t, slots[t], &r.value, pass.text)?;
        slots[t] += 1;
        object.push(first_object[f] + r.rank)?;
        field.push(r.field)?;
        at.push(r.at)?;
        h = h
            .checked_add(1)
            .filter(|&h| h < NONE)
            .ok_or(BuildError::CapacityExceeded)?;
    }
    drop(rows);
    // Fields without values start at the end.
    while next_field < n {
        first_entry[next_field] = h;
        value_start[next_field] = slots[types[next_field]];
        next_field += 1;
    }
    columns.finish(slots)?;
    object.finish()?;
    field.finish()?;
    at.finish()?;
    spans.finish()?;
    Ok(Written {
        spans: spans_path,
        len: h,
        filled,
        first_entry,
        value_start,
    })
}

/// Where to look for the histories of each field.
struct Places {
    /// Its first occupancy word, or `NONE` if every object has a start.
    words: Vec<u32>,
    /// Its first history in `starts`.
    base: Vec<u64>,
}

/// Writes `object_values/starts`, `occupied` and `before` from the spans.
/// `objects_of` is the number of objects of each field's type.
fn write_starts(
    pass: &mut Pass<'_>,
    h: &Written,
    objects_of: &[u32],
) -> Result<Places, BuildError> {
    let is_dense = |f: usize| 2 * h.filled[f] >= objects_of[f].max(1);
    // Positions of occupancy words are u32.
    let sparse = (0..objects_of.len()).filter(|&f| !is_dense(f));
    words_len(sparse.map(|f| objects_of[f])).ok_or(BuildError::CapacityExceeded)?;

    let v = pass.dir.join("object_values");
    let mut out = StartsOut {
        starts: ColumnOut::create(&v.join("starts"))?,
        occupied: ColumnOut::create(&v.join("occupied"))?,
        before: ColumnOut::create(&v.join("before"))?,
    };
    let mut spans = Run::<Span>::open(&h.spans, ROWS)?;
    let mut next = spans.next()?;
    let (mut words, mut base) = (Vec::new(), Vec::new());
    for (f, &objects) in objects_of.iter().enumerate() {
        base.push(out.starts.len());
        if is_dense(f) {
            words.push(NONE);
            for rank in 0..objects {
                // An empty history starts where the next one does.
                out.starts.push(next.map_or(h.len, |s| s.start))?;
                if next.is_some_and(|s| (s.field, s.rank) == (f as u32, rank)) {
                    next = spans.next()?;
                }
            }
        } else {
            words.push(out.occupied.len() as u32);
            let mut bits = Bits::default();
            while let Some(s) = next.filter(|s| s.field == f as u32) {
                bits.set(s.rank, &mut out)?;
                out.starts.push(s.start)?;
                next = spans.next()?;
            }
            bits.finish(objects, &mut out)?;
        }
    }
    out.starts.push(h.len)?;
    out.starts.finish()?;
    out.occupied.finish()?;
    out.before.finish()?;
    Ok(Places { words, base })
}

/// The files that lead to a history, written front to back.
struct StartsOut {
    /// Where each history starts. The next one, or `|H|`, is its end.
    starts: ColumnOut<u32>,
    /// One bit per object of a sparse field: has it a history?
    occupied: ColumnOut<u64>,
    /// Per occupancy word: set bits in the field's words before it.
    before: ColumnOut<u32>,
}

/// The occupancy bitmap of one sparse field, written word by word.
#[derive(Default)]
struct Bits {
    word: u64,
    /// The index of `word` in the field's words.
    at: u32,
    /// Set bits in the words written so far.
    count: u32,
}

impl Bits {
    /// Marks the object of `rank`, writing the words before it.
    fn set(&mut self, rank: u32, out: &mut StartsOut) -> io::Result<()> {
        while self.at < rank / 64 {
            self.flush(out)?;
        }
        self.word |= 1 << (rank % 64);
        Ok(())
    }

    /// Writes the remaining words for `objects` objects.
    fn finish(mut self, objects: u32, out: &mut StartsOut) -> io::Result<()> {
        if objects > 0 {
            while self.at < objects.div_ceil(64) {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    /// Writes one occupancy word and its exclusive prefix count before advancing.
    fn flush(&mut self, out: &mut StartsOut) -> io::Result<()> {
        out.occupied.push(self.word)?;
        out.before.push(self.count)?;
        self.count += self.word.count_ones();
        self.word = 0;
        self.at += 1;
        Ok(())
    }
}

/// The number of occupancy words for fields whose types have these many
/// objects, if every word position fits in a u32.
fn words_len(objects: impl Iterator<Item = u32>) -> Option<usize> {
    let mut total: u64 = 0;
    for n in objects {
        total = total.checked_add(u64::from(n.div_ceil(64)))?;
    }
    (total <= u64::from(u32::MAX)).then_some(total as usize)
}
