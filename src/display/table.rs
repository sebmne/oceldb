//! Tables in the style of Polars, for `Display`.
//!
//! ```text
//! events: 2
//! ┌────┬──────────┬──────────────────────┐
//! │ id ┆ activity ┆ time                 │
//! ╞════╪══════════╪══════════════════════╡
//! │ e1 ┆ pay      ┆ 2024-01-09T14:01:00Z │
//! ```
//!
//! A long table shows its first and last rows, and only those are read. A
//! table that is too wide cuts the text in its widest columns, marked by `…`.

use std::fmt::{self, Formatter, Write};
use std::time::Duration;

/// The rows shown at each end of a long table of events or objects.
pub(crate) const RECORDS: usize = 5;
/// The same for activities and object types. A log has few of them, and
/// they are its overview, so they are rarely cut.
pub(crate) const TYPES: usize = 25;
/// The width of a table, unless the format string sets one.
const WIDTH: usize = 140;

/// A table without its rows.
pub(crate) struct Table<const N: usize> {
    pub(crate) title: &'static str,
    pub(crate) header: [&'static str; N],
    /// The rows shown before and after the cut in a long table.
    pub(crate) ends: usize,
}

impl<const N: usize> Table<N> {
    /// Writes a row for each record, or only the first and last ones.
    ///
    /// `cells` gets the width of the table, as no cell needs more text.
    pub(crate) fn write<R>(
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

        writeln!(f, "{}: {}", self.title, thousands(len as u64))?;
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
pub(crate) fn list(entries: impl Iterator<Item = String>, width: usize) -> String {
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
pub(crate) fn thousands(n: u64) -> String {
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

/// A duration in its two largest units, such as `3d 4h`.
pub(crate) fn span(duration: Duration) -> String {
    let seconds = duration.as_secs();
    let (days, hours, minutes) = (seconds / 86_400, seconds / 3600 % 24, seconds / 60 % 60);
    match (days, hours, minutes, seconds) {
        (0, 0, 0, 0) if !duration.is_zero() => format!("{duration:?}"),
        (0, 0, 0, _) => format!("{seconds}s"),
        (0, 0, _, _) => format!("{minutes}m {}s", seconds % 60),
        (0, _, _, _) => format!("{hours}h {minutes}m"),
        _ => format!("{}d {hours}h", thousands(days)),
    }
}
