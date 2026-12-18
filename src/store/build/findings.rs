//! Collect non-fatal diagnostics that require a view of the complete log.
//!
//! Shared IDs, repeated edges and conflicting assignments remain in the
//! store. Importers translate these findings into counted warnings. Direct
//! builder calls return the log without a separate report.

use std::path::Path;

use crate::store::disk::StrColumn;

/// How often one kind of finding occurred, with the first occurrences.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Found {
    pub(crate) count: u64,
    pub(crate) examples: Vec<String>,
}

/// Examples kept per kind.
const EXAMPLES: usize = 3;

impl Found {
    /// Counts an occurrence and formats `example` only while the sample has room.
    pub(crate) fn add(&mut self, example: impl FnOnce() -> String) {
        self.count += 1;
        if self.examples.len() < EXAMPLES {
            self.examples.push(example());
        }
    }
}

/// Everything a build found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Findings {
    /// An event and an object with the same ID.
    pub(crate) shared_ids: Found,
    /// A link or relation that repeats an earlier one with the same ends
    /// and qualifier.
    pub(crate) duplicate_edges: Found,
    /// An object value that differs from the one before it for the same
    /// object, field and time.
    pub(crate) conflicts: Found,
}

/// The ID of the record at `pos` of a set already written to `dir`
/// (`events` or `objects`), for an example.
pub(crate) fn id_at(dir: &Path, set: &str, pos: u32) -> String {
    let d = dir.join(set);
    match StrColumn::open(&d.join("id.offsets"), &d.join("id.bytes")) {
        Ok(ids) if (pos as usize) < ids.len() => ids.get(pos).to_owned(),
        _ => format!("#{pos}"),
    }
}
