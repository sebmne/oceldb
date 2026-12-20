//! `Display` for a log and its records: tables in the style of Polars.
//!
//! ```text
//! events: 2
//! ┌────┬──────────┬──────────────────────┬─────────────────────┬──────────────────────┐
//! │ id ┆ activity ┆ time                 ┆ objects             ┆ attributes           │
//! ╞════╪══════════╪══════════════════════╪═════════════════════╪══════════════════════╡
//! │ e1 ┆ pay      ┆ 2024-01-09T14:01:00Z ┆ (o1, order): target ┆ (amount, float): 9.5 │
//! ```
//!
//! A long table shows its first and last rows, and only those are read. A
//! table that is too wide cuts the text in its widest columns, marked by `…`.

use std::fmt::{self, Display, Formatter, Write};

use crate::{Activities, Events, Fields, OCEL, OTypes, Objects, Timestamp, Values};

/// The rows shown at each end of a long table of events or objects.
const RECORDS: usize = 5;
/// The same for activities and object types. A log has few of them, and
/// they are its overview, so they are rarely cut.
const TYPES: usize = 25;
/// The width of a table, unless the format string sets one.
const WIDTH: usize = 140;

impl Display for OCEL {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let events = thousands(self.events().len());
        let objects = thousands(self.objects().len());
        writeln!(f, "OCEL: {events} events, {objects} objects")?;
        // Passing `f` on keeps the width of the format string.
        self.activities().fmt(f)?;
        f.write_char('\n')?;
        self.otypes().fmt(f)
    }
}

impl Display for Events<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "events",
            header: ["id", "activity", "time", "objects", "attributes"],
            ends: RECORDS,
        };
        table.write(f, self.clone(), |event, width| {
            let objects = event.links().map(|link| {
                let object = link.object();
                let entry = format!("({}, {})", object.id(), object.otype().name());
                match link.qualifier() {
                    Some(qualifier) => format!("{entry}: {qualifier}"),
                    None => entry,
                }
            });
            [
                event.id().to_owned(),
                event.activity().name().to_owned(),
                event.time().to_string(),
                list(objects, width),
                list(assigned(event.values()), width),
            ]
        })
    }
}

impl Display for Objects<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "objects",
            header: ["id", "type", "attributes"],
            ends: RECORDS,
        };
        table.write(f, self.clone(), |object, width| {
            let last = object.values_at(Timestamp::from_unix_micros(i64::MAX));
            [
                object.id().to_owned(),
                object.otype().name().to_owned(),
                list(assigned(last), width),
            ]
        })
    }
}

impl Display for Activities<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "activities",
            header: ["activity", "events", "attributes"],
            ends: TYPES,
        };
        table.write(f, self.clone(), |activity, width| {
            [
                activity.name().to_owned(),
                thousands(activity.events().len()),
                list(declared(activity.fields()), width),
            ]
        })
    }
}

impl Display for OTypes<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "object types",
            header: ["type", "objects", "attributes"],
            ends: TYPES,
        };
        table.write(f, self.clone(), |otype, width| {
            [
                otype.name().to_owned(),
                thousands(otype.objects().len()),
                list(declared(otype.fields()), width),
            ]
        })
    }
}

/// The name and type of each field.
fn declared(fields: Fields<'_>) -> impl Iterator<Item = String> {
    fields.map(|field| format!("({}, {})", field.name(), field.data_type()))
}

/// The name and type of each field with its value.
fn assigned(values: Values<'_>) -> impl Iterator<Item = String> {
    values.map(|(field, value)| format!("({}, {}): {value}", field.name(), field.data_type()))
}

/// A table without its rows.
struct Table<const N: usize> {
    title: &'static str,
    header: [&'static str; N],
    /// The rows shown before and after the cut in a long table.
    ends: usize,
}

impl<const N: usize> Table<N> {
    /// Writes a row for each record, or only the first and last ones.
    ///
    /// `cells` gets the width of the table, as no cell needs more text.
    fn write<R>(
        &self,
        f: &mut Formatter<'_>,
        records: impl ExactSizeIterator<Item = R> + Clone,
        cells: impl Fn(R, usize) -> [String; N],
    ) -> fmt::Result {
        let width = f.width().unwrap_or(WIDTH);
        let len = records.len();
        let cut = len > 2 * self.ends;
        let (first, last) = if cut {
            (self.ends, self.ends)
        } else {
            (len, 0)
        };
        // One character too many is enough to know that a cell will be cut.
        let cells = |r| cells(r, width).map(|text| shorten(&text, width.saturating_add(1)));
        let head: Vec<_> = records.clone().take(first).map(cells).collect();
        let tail: Vec<_> = records.skip(len - last).map(cells).collect();

        let mut widths = self.header.map(|name| name.chars().count());
        for row in head.iter().chain(&tail) {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = cell.chars().count().max(*width);
            }
        }
        // Two spaces per column, and a line before, between and after them.
        fit(&mut widths, width.saturating_sub(3 * N + 1));

        writeln!(f, "{}: {}", self.title, thousands(len))?;
        writeln!(f, "{}", border(&widths, ['┌', '─', '┬', '┐']))?;
        line(f, &widths, &self.header)?;
        writeln!(f, "{}", border(&widths, ['╞', '═', '╪', '╡']))?;
        for row in &head {
            line(f, &widths, row)?;
        }
        if cut {
            line(f, &widths, &["…"; N])?;
        }
        for row in &tail {
            line(f, &widths, row)?;
        }
        write!(f, "{}", border(&widths, ['└', '─', '┴', '┘']))
    }
}

/// The entries of a cell, separated by commas. Stops reading them once the
/// text is longer than `width`, so that it will be cut.
fn list(entries: impl Iterator<Item = String>, width: usize) -> String {
    let mut text = String::new();
    let mut length = 0;
    for entry in entries {
        if !text.is_empty() {
            text.push_str(", ");
        }
        text.push_str(&entry);
        length += entry.chars().count();
        if length > width {
            break;
        }
    }
    text
}

/// The text on one line, cut to `width` characters.
fn shorten(text: &str, width: usize) -> String {
    let mut short = String::new();
    let mut chars = text.chars();
    for c in chars.by_ref().take(width) {
        // A line break or an escape sequence would tear the table apart.
        if c.is_control() {
            short.extend(c.escape_default());
        } else {
            short.push(c);
        }
    }
    if chars.next().is_none() && short.chars().count() <= width {
        return short;
    }
    let mut short: String = short.chars().take(width.saturating_sub(1)).collect();
    short.push('…');
    short
}

/// Lowers the largest widths to one limit, so that their sum is at most
/// `available`. A column keeps at least one character.
fn fit(widths: &mut [usize], available: usize) {
    let mut sorted = widths.to_vec();
    sorted.sort_unstable();
    let mut left = available;
    for (i, &width) in sorted.iter().enumerate() {
        // What each of the remaining columns can have at most.
        let share = left / (sorted.len() - i);
        if width > share {
            for width in widths.iter_mut() {
                *width = (*width).min(share.max(1));
            }
            return;
        }
        left -= width;
    }
}

/// A row of cells, padded or cut to the widths.
fn line<T: AsRef<str>, const N: usize>(
    f: &mut Formatter<'_>,
    widths: &[usize; N],
    cells: &[T; N],
) -> fmt::Result {
    for (i, (cell, &width)) in cells.iter().zip(widths).enumerate() {
        f.write_char(if i == 0 { '│' } else { '┆' })?;
        write!(f, " {:width$} ", shorten(cell.as_ref(), width))?;
    }
    f.write_str("│\n")
}

/// A horizontal line of a left end, a filling, a crossing and a right end.
fn border(widths: &[usize], [left, fill, crossing, right]: [char; 4]) -> String {
    let mut border = String::from(left);
    for (i, width) in widths.iter().enumerate() {
        if i > 0 {
            border.push(crossing);
        }
        border.extend(std::iter::repeat_n(fill, width + 2));
    }
    border.push(right);
    border
}

/// A number with commas, such as `1,204`.
fn thousands(n: usize) -> String {
    let digits = n.to_string();
    let mut text = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

#[cfg(test)]
mod tests {
    use super::{fit, list, shorten, thousands};

    #[test]
    fn only_the_widest_columns_shrink() {
        let fitted = |mut widths: [usize; 4], available| {
            fit(&mut widths, available);
            widths
        };
        assert_eq!(fitted([5, 8, 20, 30], 63), [5, 8, 20, 30]);
        assert_eq!(fitted([5, 8, 20, 30], 53), [5, 8, 20, 20]);
        assert_eq!(fitted([5, 8, 20, 30], 33), [5, 8, 10, 10]);
        assert_eq!(fitted([5, 8, 20, 30], 0), [1, 1, 1, 1]);
    }

    #[test]
    fn a_list_stops_reading_when_it_is_too_long() {
        let entries = || ["ab", "cd", "ef"].map(String::from).into_iter();
        assert_eq!(list(entries(), 100), "ab, cd, ef");
        assert_eq!(list(entries(), 3), "ab, cd");
        assert_eq!(list(std::iter::empty(), 100), "");
    }

    #[test]
    fn text_stays_on_one_line() {
        assert_eq!(shorten("äöü", 3), "äöü");
        assert_eq!(shorten("äöüß", 3), "äö…");
        assert_eq!(shorten("a\nb", 10), "a\\nb");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1_202_267), "1,202,267");
    }
}
