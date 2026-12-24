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

use std::fmt::{self, Formatter};

/// The rows shown at each end of a long table of events or objects.
pub(super) const RECORDS: usize = 5;
/// The same for activities and object types. A log has few of them, and
/// they are its overview, so they are rarely cut.
pub(super) const TYPES: usize = 25;
/// The width of a table, unless the format string sets one.
const WIDTH: usize = 140;

/// A table without its rows.
pub(super) struct Table<const N: usize> {
    pub(super) title: &'static str,
    pub(super) header: [&'static str; N],
    /// The rows shown before and after the cut in a long table.
    pub(super) ends: usize,
}

impl<const N: usize> Table<N> {
    /// Writes a row for each record, or only the first and last ones.
    ///
    /// `cells` gets the width of the table, as no cell needs more text.
    pub(super) fn write<R>(
        &self,
        f: &mut Formatter<'_>,
        mut records: impl ExactSizeIterator<Item = R>,
        cells: impl Fn(R, usize) -> [String; N],
    ) -> fmt::Result {
        let width = f.width().unwrap_or(WIDTH);
        let count = records.len();
        // One character too many is enough to know that a cell will be cut.
        let cells = |record| cells(record, width).map(|text| shorten(&text, width + 1));

        let mut rows = vec![self.header.map(str::to_owned)];
        if count > 2 * self.ends {
            rows.extend(records.by_ref().take(self.ends).map(&cells));
            rows.push(self.header.map(|_| "…".to_owned()));
            records.nth(count - 2 * self.ends - 1);
        }
        rows.extend(records.map(&cells));

        let longest = |i: usize| rows.iter().map(|row| row[i].chars().count()).max();
        let widths = std::array::from_fn(|i| longest(i).unwrap_or(0));
        // Two spaces per column, and a line before, between and after them.
        let widths = fit(widths, width.saturating_sub(3 * N + 1));

        writeln!(f, "{}: {}", self.title, thousands(count))?;
        writeln!(f, "┌{}┐", border(&widths, "─", "┬"))?;
        for (i, row) in rows.iter().enumerate() {
            writeln!(f, "│{}│", line(&widths, row))?;
            if i == 0 {
                writeln!(f, "╞{}╡", border(&widths, "═", "╪"))?;
            }
        }
        write!(f, "└{}┘", border(&widths, "─", "┴"))
    }
}

/// The entries of a cell, separated by commas. Stops reading them once the
/// text is longer than `width`, so that it will be cut.
pub(super) fn list(entries: impl Iterator<Item = String>, width: usize) -> String {
    let mut text = String::new();
    for entry in entries {
        if !text.is_empty() {
            text.push_str(", ");
        }
        text.push_str(&entry);
        // A character has at most four bytes.
        if text.len() > 4 * width {
            break;
        }
    }
    text
}

/// The text on one line, cut to `width` characters.
fn shorten(text: &str, width: usize) -> String {
    let mut short = String::new();
    for c in text.chars().take(width + 1) {
        // A line break or an escape sequence would tear the table apart.
        match c.is_control() {
            true => short.extend(c.escape_default()),
            false => short.push(c),
        }
    }
    match short.chars().count() > width {
        true => short
            .chars()
            .take(width.saturating_sub(1))
            .chain(['…'])
            .collect(),
        false => short,
    }
}

/// Cuts the widest columns to one limit, so that all of them together have at
/// most `available` characters. A column keeps at least one.
fn fit<const N: usize>(widths: [usize; N], available: usize) -> [usize; N] {
    let cut = |limit: usize| widths.map(|width| width.min(limit));
    let is_narrow = |limit: &usize| cut(*limit).iter().sum::<usize>() <= available;
    let widest = widths.into_iter().max().unwrap_or(0);
    cut((1..=widest).rev().find(is_narrow).unwrap_or(1))
}

/// The cells of a row, padded or cut to the widths.
fn line<const N: usize>(widths: &[usize; N], cells: &[String; N]) -> String {
    let cells = cells.iter().zip(widths);
    let cells = cells.map(|(cell, &width)| format!(" {:width$} ", shorten(cell, width)));
    cells.collect::<Vec<_>>().join("┆")
}

/// A horizontal line that is crossed between the columns.
fn border(widths: &[usize], fill: &str, crossing: &str) -> String {
    let columns = widths.iter().map(|width| fill.repeat(width + 2));
    columns.collect::<Vec<_>>().join(crossing)
}

/// A number with commas, such as `1,204`.
pub(super) fn thousands(n: usize) -> String {
    match n {
        ..1000 => n.to_string(),
        _ => format!("{},{:03}", thousands(n / 1000), n % 1000),
    }
}
