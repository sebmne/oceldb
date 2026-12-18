//! Write object histories and their lookup ranges in the fourth builder pass.
//!
//! Sorting by field and object rank keeps each history contiguous. Initial
//! assignments precede dated ones. Within each group, time and input order
//! break ties. The shift in `object_fields/shift` translates the global
//! history index to a slot in the corresponding typed column.
//!
//! A field uses dense bounds when at least half the objects of its type
//! have a history for that field. Otherwise an occupancy bitmap maps
//! object ranks to the smaller table of nonempty histories.

use std::fs;
use std::io;
use std::path::PathBuf;

use super::super::BuildError;
use super::super::catalog::{Catalog, FieldDecls};
use super::super::external::{Frozen, Run, Sorter};
use super::super::findings::id_at;
use super::super::rows::{Entry, ObjectValueIn, Span, Val};
use super::Pass;
use super::catalogs::mkdir;
use super::columns::Columns;
use super::join::join;
use super::out::ColumnOut;
use super::records::Records;
use crate::store::NONE;
use crate::store::attrs::{TYPES, encode};
use crate::store::column::Column;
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
        .map(|&i| encode(fields.data_type[i]) as usize)
        .collect();
    // Where each field's objects start, for examples.
    let starts: Vec<u32> = order
        .iter()
        .map(|&i| objects.per_owner[..fields.owner[i] as usize].iter().sum())
        .collect();
    let dir = pass.dir.to_owned();
    let describe = |e: &Entry| {
        let f = e.field as usize;
        let object = id_at(&dir, "objects", starts[f] + e.rank);
        let at = match e.dated {
            0 => String::from("initial"),
            _ => Timestamp::from_unix_micros(e.at).to_string(),
        };
        format!("object {object:?}, {:?} at {at}", fields.name[order[f]])
    };
    let h = write_entries(pass, entries, &types, &describe)?;
    let objects_of: Vec<u32> = order
        .iter()
        .map(|&i| objects.per_owner[fields.owner[i] as usize])
        .collect();
    let bounds = write_bounds(pass, &h, &objects_of)?;
    fs::remove_file(&h.spans)?;

    let f = pass.dir.join("object_fields");
    let shift: Vec<u32> = (0..order.len())
        .map(|f| h.value_start[f].wrapping_sub(h.first_entry[f]))
        .collect();
    Column::write(&f.join("shift"), &shift)?;
    Column::write(&f.join("words"), &bounds.words)?;
    Column::write(&f.join("base"), &bounds.base)?;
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
    let spill = &mut *pass.spill;
    join(
        values.finish(spill)?,
        |r| r.object,
        &objects.table,
        text,
        |r, id| {
            let name = &names.names[r.name as usize];
            let decl = fields
                .get(id.owner, name)
                .ok_or_else(|| BuildError::UnknownField(name.clone()))?;
            if r.value.data_type() != fields.data_type[decl] {
                return Err(BuildError::TypeMismatch(name.clone()));
            }
            let row = Entry {
                field: stored[decl],
                rank: id.rank,
                dated: r.dated,
                _pad: 0,
                at: r.at,
                seq: r.seq,
                value: r.value,
            };
            Ok(entries.push(row, spill)?)
        },
    )?;
    Ok(entries)
}

/// Whether two values of one field are equal: strings by their bytes,
/// everything else by its bits.
fn same_value(a: &Val, b: &Val, text: &Frozen) -> bool {
    if a.data_type == u32::from(encode(DataType::String)) {
        text.bytes(a.text) == text.bytes(b.text)
    } else {
        a.bits == b.bits
    }
}

/// What writing H leaves for the bounds.
struct Written {
    /// The span of every (field, object) with a history, in order, in a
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

/// Writes H (`object_values/at` and the value columns) and the span of
/// each (field, object). `types` is each field's data type.
fn write_entries(
    pass: &mut Pass<'_>,
    entries: Sorter<Entry>,
    types: &[usize],
    describe: &dyn Fn(&Entry) -> String,
) -> Result<Written, BuildError> {
    let n = types.len();
    let v = mkdir(pass.dir, "object_values")?;
    let mut columns = Columns::create(&v)?;
    let mut at = ColumnOut::<i64>::create(&v.join("at"))?;
    let spans_path = pass.spill.path("spans")?;
    let mut spans = ColumnOut::<Span>::create(&spans_path)?;
    let mut filled = vec![0u32; n];
    let mut slots = [0u32; TYPES as usize];
    let mut first_entry = vec![0u32; n];
    let mut value_start = vec![0u32; n];
    // Fields before this one have their starts set.
    let mut next_field = 0usize;
    let mut open: Option<Span> = None;
    let mut h = 0u32;
    // The entry before, to find two values at one time.
    let mut before: Option<Entry> = None;

    let mut rows = entries.finish(pass.spill)?;
    loop {
        let row = rows.next_row()?;
        // Close the open span when the (field, object) changes.
        if let Some(span) = open
            && row.is_none_or(|r| (r.field, r.rank) != (span.field, span.rank))
        {
            spans.push(Span { end: h, ..span })?;
            open = None;
        }
        let Some(r) = row else { break };
        if let Some(b) = before
            && (b.field, b.rank, b.dated, b.at) == (r.field, r.rank, r.dated, r.at)
            && !same_value(&b.value, &r.value, pass.text)
        {
            pass.found.conflicts.add(|| describe(&r));
        }
        before = Some(r);
        while next_field <= r.field as usize {
            first_entry[next_field] = h;
            value_start[next_field] = slots[types[next_field]];
            next_field += 1;
        }
        let span = open.get_or_insert_with(|| {
            filled[r.field as usize] += 1;
            Span {
                field: r.field,
                rank: r.rank,
                start: h,
                dated: h,
                end: h,
            }
        });
        if r.dated == 0 {
            span.dated = h + 1;
        }
        let t = r.value.data_type as usize;
        columns.set(t, slots[t], &r.value, pass.text)?;
        slots[t] += 1;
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

/// Where each field's bounds start.
struct Bounds {
    /// Per field: its first occupancy word, or `NONE` if it is dense.
    words: Vec<u32>,
    /// Per field: its first pair in `bounds`.
    base: Vec<u64>,
}

/// Writes `object_values/bounds`, `occupied` and `before` from the spans.
/// `objects_of` is the number of objects of each field's type.
fn write_bounds(
    pass: &mut Pass<'_>,
    h: &Written,
    objects_of: &[u32],
) -> Result<Bounds, BuildError> {
    let n = objects_of.len();
    let dense: Vec<bool> = (0..n)
        .map(|f| 2 * h.filled[f] >= objects_of[f].max(1))
        .collect();
    // Positions of occupancy words are u32.
    words_len((0..n).map(|f| if dense[f] { 0 } else { objects_of[f] }))
        .ok_or(BuildError::CapacityExceeded)?;

    let v = pass.dir.join("object_values");
    let mut out = BoundsOut {
        bounds: ColumnOut::create(&v.join("bounds"))?,
        occupied: ColumnOut::create(&v.join("occupied"))?,
        before: ColumnOut::create(&v.join("before"))?,
        end: 0,
    };
    let mut spans = Run::<Span>::open(&h.spans, ROWS)?;
    let mut next = spans.next()?;
    let mut words = Vec::with_capacity(n);
    let mut base = Vec::with_capacity(n);
    for (f, &objects) in objects_of.iter().enumerate() {
        let f = f as u32;
        base.push(out.bounds.len() / 2);
        if dense[f as usize] {
            words.push(NONE);
            for rank in 0..objects {
                match next {
                    Some(s) if (s.field, s.rank) == (f, rank) => {
                        out.pair(s)?;
                        next = spans.next()?;
                    }
                    _ => out.empty()?,
                }
            }
        } else {
            words.push(out.occupied.len() as u32);
            let mut bits = Bits::default();
            while let Some(s) = next.filter(|s| s.field == f) {
                bits.set(s.rank, &mut out)?;
                out.pair(s)?;
                next = spans.next()?;
            }
            bits.finish(objects, &mut out)?;
        }
    }
    out.bounds.push(out.end.max(h.len))?;
    out.bounds.finish()?;
    out.occupied.finish()?;
    out.before.finish()?;
    Ok(Bounds { words, base })
}

/// The bounds files, written front to back.
struct BoundsOut {
    /// Each pair identifies the start and first dated entry of a history.
    /// The next pair or the final sentinel supplies the exclusive end.
    bounds: ColumnOut<u32>,
    /// One bit per object of a sparse field: has it a history?
    occupied: ColumnOut<u64>,
    /// Per occupancy word: set bits in the field's words before it.
    before: ColumnOut<u32>,
    /// The end of the last history written.
    end: u32,
}

impl BoundsOut {
    /// Writes the starts of the initial and dated ranges. The next pair supplies the end.
    fn pair(&mut self, s: Span) -> io::Result<()> {
        self.bounds.push(s.start)?;
        self.bounds.push(s.dated)?;
        self.end = s.end;
        Ok(())
    }

    /// An empty history, in a dense field.
    fn empty(&mut self) -> io::Result<()> {
        self.bounds.push(self.end)?;
        self.bounds.push(self.end)
    }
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
    fn set(&mut self, rank: u32, out: &mut BoundsOut) -> io::Result<()> {
        while self.at < rank / 64 {
            self.flush(out)?;
        }
        self.word |= 1 << (rank % 64);
        Ok(())
    }

    /// Writes the remaining words for `objects` objects.
    fn finish(mut self, objects: u32, out: &mut BoundsOut) -> io::Result<()> {
        if objects > 0 {
            while self.at < objects.div_ceil(64) {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    /// Writes one occupancy word and its exclusive prefix count before advancing.
    fn flush(&mut self, out: &mut BoundsOut) -> io::Result<()> {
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

#[cfg(test)]
mod tests {
    use super::words_len;

    #[test]
    fn occupancy_words_beyond_u32_are_refused() {
        // 10 million objects, 215 fields: 33 593 750 words, 269 MB.
        assert_eq!(
            words_len(std::iter::repeat_n(10_000_000, 215)),
            Some(33_593_750)
        );
        assert_eq!(words_len([64, 65, 0].into_iter()), Some(3));
        let max = std::iter::repeat_n(u32::MAX, 64);
        assert_eq!(words_len(max), None);
        assert_eq!(words_len(std::iter::empty()), Some(0));
    }
}
