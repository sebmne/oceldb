//! Resolve ID references by merging two hash-ordered streams.
//!
//! Only the current group of equal hashes needs to remain in memory. All
//! references in that group can reuse the same table rows. The final byte
//! comparison distinguishes IDs even when their hashes collide.

use std::path::Path;

use super::super::BuildError;
use super::super::external::{Frozen, Row, Run, Sorted, Str};
use super::super::rows::IdRow;

/// Rows read from a table file at a time.
const ROWS: usize = 4096;

/// Joins references, sorted by the hash of the ID they name, with an ID
/// table sorted by hash. Calls `each` with every reference and the table
/// row of its ID. IDs with equal hashes are told apart by their bytes.
///
/// # Errors
///
/// [`BuildError::UnknownId`] for a reference to an ID not in the table,
/// and any error `each` returns.
pub(super) fn join<R: Row>(
    mut refs: Sorted<R>,
    id: fn(&R) -> Str,
    table: &Path,
    text: &Frozen,
    mut each: impl FnMut(R, IdRow) -> Result<(), BuildError>,
) -> Result<(), BuildError> {
    let mut rows = Run::<IdRow>::open(table, ROWS)?;
    let mut peek = rows.next()?;
    // Table rows with the hash of the current reference.
    let mut group: Vec<IdRow> = Vec::new();
    while let Some(r) = refs.next_row()? {
        let s = id(&r);
        if group.first().is_none_or(|g| g.id.hash != s.hash) {
            group.clear();
            while let Some(t) = peek.filter(|t| t.id.hash <= s.hash) {
                if t.id.hash == s.hash {
                    group.push(t);
                }
                peek = rows.next()?;
            }
        }
        let name = text.bytes(s);
        // Almost always one ID with this hash; still compare the bytes.
        match group.iter().find(|g| text.bytes(g.id) == name) {
            Some(&row) => each(r, row)?,
            None => return Err(BuildError::UnknownId(text.get(s))),
        }
    }
    Ok(())
}
