//! Index the two endpoint maps of each recorded edge occurrence.
//!
//! Links have an event and an object. Relations have a source and a target
//! object. Both retain input order within the first endpoint. The reverse
//! index visits those same occurrences grouped by the second endpoint.
//!
//! [`EdgeFiles`] selects the column names and the redundant endpoint column
//! used to avoid random reads during reverse traversal.

use std::collections::HashSet;
use std::path::Path;

use super::super::BuildError;
use super::super::external::Sorter;
use super::super::findings::id_at;
use super::super::rows::{Back, Edge, EdgeHalf, EdgeIn};
use super::Pass;
use super::catalogs::mkdir;
use super::join::join;
use super::out::{ColumnOut, FibresOut};
use super::records::Records;
use crate::store::NONE;

/// Where one kind of edge set goes in the store.
pub(super) struct EdgeFiles {
    /// The set's directory, with a column for each end.
    set: &'static str,
    /// One edge, in words.
    noun: &'static str,
    from_column: &'static str,
    to_column: &'static str,
    /// The first end's directory and the name of its fibres there.
    from_dir: &'static str,
    from_fibres: &'static str,
    /// The second end's directory and the name of its fibres there.
    to_dir: &'static str,
    to_fibres: &'static str,
    /// The column beside the second end's fibres that holds the first end
    /// of each member, so walking them needs no lookup.
    back_column: &'static str,
}

/// Maps event–object links to event fibres and object timelines.
pub(super) const LINKS: EdgeFiles = EdgeFiles {
    set: "links",
    noun: "link",
    from_column: "event",
    to_column: "object",
    from_dir: "events",
    from_fibres: "links",
    to_dir: "objects",
    to_fibres: "links",
    back_column: "links.event",
};

/// Maps directed relations to outgoing and incoming object fibres.
pub(super) const RELATIONS: EdgeFiles = EdgeFiles {
    set: "relations",
    noun: "relation",
    from_column: "source",
    to_column: "target",
    from_dir: "objects",
    from_fibres: "out",
    to_dir: "objects",
    to_fibres: "in",
    back_column: "in.source",
};

/// Resolves both ends of `rows` and writes the edge set and its fibres.
/// `qualifiers` maps the builder's qualifier positions to the stored ones.
pub(super) fn write(
    pass: &mut Pass<'_>,
    rows: Sorter<EdgeIn>,
    files: &EdgeFiles,
    from: &Records,
    to: &Records,
    qualifiers: &[u32],
) -> Result<(), BuildError> {
    let edges = resolve(pass, rows, &from.table, &to.table)?;
    let back = write_edges(pass, edges, files, from.len, qualifiers)?;
    write_back(pass, back, files, to.len)
}

/// Resolves the first end, re-sorts by the second, resolves that, and
/// returns the edges sorted into their stored order.
fn resolve(
    pass: &mut Pass<'_>,
    rows: Sorter<EdgeIn>,
    from_table: &Path,
    to_table: &Path,
) -> Result<Sorter<Edge>, BuildError> {
    let text = pass.text;
    let mut half = pass.sorter::<EdgeHalf>("half");
    let spill = &mut *pass.spill;
    join(
        rows.finish(spill)?,
        |r| r.from,
        from_table,
        text,
        |r, id| {
            let row = EdgeHalf {
                seq: r.seq,
                to: r.to,
                from: id.pos,
                qualifier: r.qualifier,
            };
            Ok(half.push(row, spill)?)
        },
    )?;
    let mut full = pass.sorter::<Edge>("edges");
    let spill = &mut *pass.spill;
    join(
        half.finish(spill)?,
        |r| r.to,
        to_table,
        text,
        |r, id| {
            let row = Edge {
                seq: r.seq,
                from: r.from,
                to: id.pos,
                qualifier: r.qualifier,
                _pad: 0,
            };
            Ok(full.push(row, spill)?)
        },
    )?;
    Ok(full)
}

/// Writes forward edges and returns the rows for sorting by the other
/// endpoint to build the reverse index.
fn write_edges(
    pass: &mut Pass<'_>,
    edges: Sorter<Edge>,
    files: &EdgeFiles,
    from_len: u32,
    qualifiers: &[u32],
) -> Result<Sorter<Back>, BuildError> {
    let s = mkdir(pass.dir, files.set)?;
    let mut from = ColumnOut::<u32>::create(&s.join(files.from_column))?;
    let mut to = ColumnOut::<u32>::create(&s.join(files.to_column))?;
    let mut qualifier = ColumnOut::<u32>::create(&s.join("qualifier"))?;
    let from_dir = pass.dir.join(files.from_dir);
    let mut fibres = FibresOut::create(&from_dir, files.from_fibres, from_len)?;
    let mut back = pass.sorter::<Back>("back");

    // The (second end, qualifier) of the current first end's edges, to
    // find repeats; edges with one first end are contiguous.
    let mut seen: HashSet<(u32, u32)> = HashSet::new();
    let mut current = NONE;

    let mut rows = edges.finish(pass.spill)?;
    let mut pos = 0u32;
    while let Some(r) = rows.next_row()? {
        if r.from != current {
            seen.clear();
            current = r.from;
        }
        if !seen.insert((r.to, r.qualifier)) {
            let dir = pass.dir;
            pass.found.duplicate_edges.add(|| {
                let a = id_at(dir, files.from_dir, r.from);
                let b = id_at(dir, files.to_dir, r.to);
                format!("{} {a:?} to {b:?}", files.noun)
            });
        }
        from.push(r.from)?;
        to.push(r.to)?;
        qualifier.push(match r.qualifier {
            NONE => NONE,
            q => qualifiers[q as usize],
        })?;
        fibres.push(r.from, pos)?;
        let row = Back {
            to: r.to,
            edge: pos,
            from: r.from,
            _pad: 0,
        };
        back.push(row, pass.spill)?;
        pos += 1;
    }
    drop(rows);
    from.finish()?;
    to.finish()?;
    qualifier.finish()?;
    fibres.finish()?;
    Ok(back)
}

/// Writes the second end's fibres and, beside them, the first end of
/// each member.
fn write_back(
    pass: &mut Pass<'_>,
    back: Sorter<Back>,
    files: &EdgeFiles,
    to_len: u32,
) -> Result<(), BuildError> {
    let to_dir = pass.dir.join(files.to_dir);
    let mut fibres = FibresOut::create(&to_dir, files.to_fibres, to_len)?;
    let mut column = ColumnOut::<u32>::create(&to_dir.join(files.back_column))?;
    let mut rows = back.finish(pass.spill)?;
    while let Some(r) = rows.next_row()? {
        fibres.push(r.to, r.edge)?;
        column.push(r.from)?;
    }
    fibres.finish()?;
    column.finish()?;
    Ok(())
}
