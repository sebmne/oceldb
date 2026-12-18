//! The first pass: events and objects get their positions.

use std::cmp::Ordering;
use std::path::{Path, PathBuf};

use super::super::BuildError;
use super::super::catalog::Catalog;
use super::super::external::{Run, Sorter, Str};
use super::super::rows::{EventIn, IdRow, ObjectIn, Pair};
use super::Pass;
use super::catalogs::{mkdir, names};
use super::out::{ColumnOut, FibresOut, StrOut};
use crate::store::index::NameIndex;

/// A written record set (E or O), as later passes need it.
pub(super) struct Records {
    /// The IDs sorted by hash, each with its record's position, owner and
    /// rank: the right side of every join on this set's IDs.
    pub(super) table: PathBuf,
    /// The number of records.
    pub(super) len: u32,
    /// The number of records per activity or object type.
    pub(super) per_owner: Vec<u32>,
}

/// Writes `events/` and `activities/`. Events are stored by (time, input);
/// their fibres over the activities need a second sort.
pub(super) fn events(
    pass: &mut Pass<'_>,
    rows: Sorter<EventIn>,
    activities: &Catalog,
) -> Result<Records, BuildError> {
    let e = mkdir(pass.dir, "events")?;
    let mut id = StrOut::create(&e, "id")?;
    let mut time = ColumnOut::<i64>::create(&e.join("time"))?;
    let mut activity = ColumnOut::<u32>::create(&e.join("activity"))?;
    let mut rank = ColumnOut::<u32>::create(&e.join("rank"))?;
    let mut ranks = Ranks::new(activities);
    let mut ids = pass.sorter::<IdRow>("ids");
    let mut by_activity = pass.sorter::<Pair>("by_activity");

    let mut rows = rows.finish(pass.spill)?;
    let mut pos = 0u32;
    while let Some(row) = rows.next_row()? {
        let r = ranks.next(row.activity);
        id.push(pass.text.bytes(row.id))?;
        time.push(row.time)?;
        activity.push(row.activity)?;
        rank.push(r)?;
        ids.push(IdRow::new(row.id, pos, row.activity, r), pass.spill)?;
        let pair = Pair {
            y: row.activity,
            x: pos,
        };
        by_activity.push(pair, pass.spill)?;
        pos += 1;
    }
    drop(rows);
    id.finish()?;
    time.finish()?;
    activity.finish()?;
    rank.finish()?;

    let a = names(pass.dir, "activities", &activities.strs())?;
    let mut fibres = FibresOut::create(&a, "events", activities.names.len() as u32)?;
    let mut pairs = by_activity.finish(pass.spill)?;
    while let Some(p) = pairs.next_row()? {
        fibres.push(p.y, p.x)?;
    }
    fibres.finish()?;

    let table = id_table(pass, ids, &e.join("id.index"), pos)?;
    Ok(Records {
        table,
        len: pos,
        per_owner: ranks.counts,
    })
}

/// Writes `objects/` (without its link and relation columns) and
/// `otypes/`. Objects are stored by (type, input), so their fibres over
/// the types are written in the same pass.
pub(super) fn objects(
    pass: &mut Pass<'_>,
    rows: Sorter<ObjectIn>,
    otypes: &Catalog,
) -> Result<Records, BuildError> {
    let o = mkdir(pass.dir, "objects")?;
    let t = names(pass.dir, "otypes", &otypes.strs())?;
    let mut id = StrOut::create(&o, "id")?;
    let mut otype = ColumnOut::<u32>::create(&o.join("otype"))?;
    let mut fibres = FibresOut::create(&t, "objects", otypes.names.len() as u32)?;
    let mut ranks = Ranks::new(otypes);
    let mut ids = pass.sorter::<IdRow>("ids");

    let mut rows = rows.finish(pass.spill)?;
    let mut pos = 0u32;
    while let Some(row) = rows.next_row()? {
        let r = ranks.next(row.otype);
        id.push(pass.text.bytes(row.id))?;
        otype.push(row.otype)?;
        fibres.push(row.otype, pos)?;
        ids.push(IdRow::new(row.id, pos, row.otype, r), pass.spill)?;
        pos += 1;
    }
    drop(rows);
    id.finish()?;
    otype.finish()?;
    fibres.finish()?;

    let table = id_table(pass, ids, &o.join("id.index"), pos)?;
    Ok(Records {
        table,
        len: pos,
        per_owner: ranks.counts,
    })
}

/// The rank of each record within its owner, handed out in order.
struct Ranks {
    counts: Vec<u32>,
}

impl Ranks {
    /// Starts independent rank counters, including owners with no records.
    fn new(owners: &Catalog) -> Self {
        Self {
            counts: vec![0; owners.names.len()],
        }
    }

    /// Assigns the next zero-based rank within one activity or object type.
    fn next(&mut self, owner: u32) -> u32 {
        let count = &mut self.counts[owner as usize];
        *count += 1;
        *count - 1
    }
}

/// Sorts the IDs by hash, writes the name index at `index`, checks for
/// duplicates, and keeps the sorted rows in a spill file for the joins.
fn id_table(
    pass: &mut Pass<'_>,
    ids: Sorter<IdRow>,
    index: &Path,
    len: u32,
) -> Result<PathBuf, BuildError> {
    let mut rows = ids.finish(pass.spill)?;
    let path = pass.spill.path("table")?;
    let mut table = ColumnOut::<IdRow>::create(&path)?;
    let text = pass.text;
    let mut duplicate = None;
    // IDs with the hash of the current row, to compare by bytes.
    let mut group: Vec<Str> = Vec::new();
    let entries = std::iter::from_fn(|| {
        let row = match rows.next_row() {
            Ok(Some(row)) => row,
            Ok(None) => return None,
            Err(e) => return Some(Err(e)),
        };
        if group.first().is_some_and(|g| g.hash != row.id.hash) {
            group.clear();
        }
        let id = text.bytes(row.id);
        if duplicate.is_none() && group.iter().any(|&g| text.bytes(g) == id) {
            duplicate = Some(text.get(row.id));
        }
        group.push(row.id);
        if let Err(e) = table.push(row) {
            return Some(Err(e));
        }
        Some(Ok((row.id.hash, row.pos)))
    });
    NameIndex::write_sorted(index, len as usize, entries)?;
    if let Some(id) = duplicate {
        return Err(BuildError::DuplicateId(id));
    }
    table.finish()?;
    Ok(path)
}

/// Finds IDs shared by an event and an object: a merge join of the two
/// ID tables, both sorted by hash.
pub(super) fn shared_ids(
    pass: &mut Pass<'_>,
    events: &Records,
    objects: &Records,
) -> Result<(), BuildError> {
    const ROWS: usize = 4096;
    let text = pass.text;
    let mut e = Run::<IdRow>::open(&events.table, ROWS)?;
    let mut o = Run::<IdRow>::open(&objects.table, ROWS)?;
    let (mut a, mut b) = (e.next()?, o.next()?);
    let (mut xs, mut ys) = (Vec::new(), Vec::new());
    while let (Some(x), Some(y)) = (a, b) {
        match x.id.hash.cmp(&y.id.hash) {
            Ordering::Less => a = e.next()?,
            Ordering::Greater => b = o.next()?,
            Ordering::Equal => {
                let hash = x.id.hash;
                xs.clear();
                ys.clear();
                while let Some(x) = a.filter(|x| x.id.hash == hash) {
                    xs.push(x.id);
                    a = e.next()?;
                }
                while let Some(y) = b.filter(|y| y.id.hash == hash) {
                    ys.push(y.id);
                    b = o.next()?;
                }
                for &x in &xs {
                    if ys.iter().any(|&y| text.bytes(y) == text.bytes(x)) {
                        pass.found.shared_ids.add(|| text.get(x));
                    }
                }
            }
        }
    }
    Ok(())
}
