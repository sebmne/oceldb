//! Collect non-fatal diagnostics that require a view of the complete log.
//!
//! Shared IDs, repeated edges and conflicting assignments remain in the
//! store. Importers translate these findings into counted warnings. Direct
//! builder calls return the log without a separate report.

use std::path::Path;

use super::BuildError;
use crate::store::files::open::Folder;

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

/// References to records that do not exist, in one kind of rows.
///
/// They are found in the order of hashes. To give the first ones in the file
/// as examples, this keeps the ones with the smallest input positions.
pub(super) struct Dangling {
    /// Whether to leave them out, or to fail at the first one.
    skip: bool,
    count: u64,
    /// The first ones with their input positions, in order.
    first: Vec<(u64, String)>,
}

impl Dangling {
    pub(super) fn new(skip: bool) -> Self {
        Self {
            skip,
            count: 0,
            first: Vec::new(),
        }
    }

    /// Counts a reference to the unknown `id` in the row given as number
    /// `seq`, which `row` describes.
    pub(super) fn add(
        &mut self,
        seq: u64,
        id: String,
        row: impl FnOnce() -> String,
    ) -> Result<(), BuildError> {
        if !self.skip {
            return Err(BuildError::UnknownId(id));
        }
        self.count += 1;
        let place = self.first.partition_point(|f| f.0 < seq);
        if place < EXAMPLES {
            let example = format!("{}, but there is no {id:?}", row());
            self.first.insert(place, (seq, example));
            self.first.truncate(EXAMPLES);
        }
        Ok(())
    }

    /// Adds what was found to the findings of the build.
    pub(super) fn report(self, found: &mut Found) {
        found.count += self.count;
        let room = EXAMPLES.saturating_sub(found.examples.len());
        let examples = self.first.into_iter().map(|(_, example)| example);
        found.examples.extend(examples.take(room));
    }
}

/// Everything a build found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Findings {
    /// Links, relations and values left out because they name an unknown ID.
    pub(crate) dangling: Found,
    /// Event values left out because the event has one for the field.
    pub(crate) duplicate_values: Found,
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
    match Folder(dir.join(set)).strings("id") {
        Ok(ids) if (pos as usize) < ids.len() => ids.get(pos).to_owned(),
        _ => format!("#{pos}"),
    }
}
