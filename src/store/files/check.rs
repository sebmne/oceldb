//! Checks that the tables fit together. They read everything, so only debug
//! builds run them, see [`VERIFY`](super::VERIFY).

use std::io;
use std::path::Path;

use super::invalid;
use crate::store::Store;
use crate::store::column::{Column, Lists, NONE, Ranges};
use crate::store::names::{EMPTY, Names};
use crate::store::row::*;
use crate::store::tables::Fields;

/// Checks everything that the reading code relies on.
pub(super) fn check(store: &Store, dir: &Path) -> io::Result<()> {
    let (events, objects) = (&store.events, &store.objects);
    let (links, relations, changes) = (&store.links, &store.relations, &store.changes);
    let is_known = |q: &u32| *q == NONE || (*q as usize) < store.qualifiers.len();
    let check = |file: &str, is_right: bool, why: &str| match is_right {
        true => Ok(()),
        false => Err(invalid(&dir.join(file), why)),
    };
    let sorted = events.time.as_slice().is_sorted();
    check("events/time", sorted, "not in time order")?;
    let grouped = are_lists(&events.activity, &events.by_activity);
    check("events/activity", grouped, "not grouped by activity")?;
    let sorted = are_ranges(&objects.otype, &objects.by_otype);
    check("objects/otype", sorted, "not sorted by type")?;

    let sorted = are_ranges(&links.event, &links.by_event);
    check("links/event", sorted, "not sorted by event")?;
    let grouped = are_lists(&links.object, &links.by_object);
    check("links/object", grouped, "not grouped by object")?;
    let copied = is_copy(&links.event_by_object, &links.event, &links.by_object);
    check("links/object.event", copied, "not the events of the links")?;
    let known = links.qualifier.as_slice().iter().all(is_known);
    check("links/qualifier", known, "unknown qualifier")?;

    let sorted = are_ranges(&relations.source, &relations.by_source);
    check("relations/source", sorted, "not sorted by source")?;
    let grouped = are_lists(&relations.target, &relations.by_target);
    check("relations/target", grouped, "not grouped by target")?;
    let (copy, by_target) = (&relations.source_by_target, &relations.by_target);
    let copied = is_copy(copy, &relations.source, by_target);
    check("relations/target.source", copied, "not the sources")?;
    let known = relations.qualifier.as_slice().iter().all(is_known);
    check("relations/qualifier", known, "unknown qualifier")?;

    let why = "not sorted by owner, or an owner has a name twice";
    check("event_fields", are_fields(&store.event_fields), why)?;
    check("object_fields", are_fields(&store.object_fields), why)?;
    check("event_values", has_event_values(store), "out of range")?;
    let sorted = are_ranges(&changes.field, &changes.by_field);
    check("object_values/field", sorted, "not sorted by field")?;
    match find_wrong_history(store) {
        Some(why) => Err(invalid(&dir.join("object_values"), why)),
        None => Ok(()),
    }
}

fn has_event_values(store: &Store) -> bool {
    let (fields, values) = (&store.event_fields, &store.event_values);
    let by_activity = &store.events.by_activity;
    let mut ranks = store
        .activities
        .rows()
        .flat_map(|a| (0..).zip(by_activity.get(a)));
    ranks.all(|(rank, e)| values.rank[e.index()] == rank)
        && rows::<EventFieldRow>(fields.len()).all(|f| {
            let events = by_activity.get(fields.owner.get(f)).len();
            let end = values.start[f.index()] as usize + events;
            end <= values.slots.len(fields.data_type.get(f))
        })
}

fn find_wrong_history(store: &Store) -> Option<&'static str> {
    let (fields, changes, values) = (&store.object_fields, &store.changes, &store.object_values);
    let starts = &values.starts;
    let ends = (starts[0].index(), starts[starts.len() - 1].index());
    if !starts.is_sorted() || ends != (0, changes.len()) {
        return Some("the histories are not one after the other");
    }
    // The histories and words of the fields before.
    let (mut histories, mut words) = (0, 0);
    for f in rows::<ObjectFieldRow>(fields.len()) {
        let objects = Rows::from(store.objects.by_otype.get(fields.owner.get(f)));
        if values.base[f.index()] != histories {
            return Some("the fields are not one after the other");
        }
        histories += match values.words[f.index()] {
            NONE => objects.len() as u64,
            first => {
                let range = words..words + objects.len().div_ceil(64);
                let Some(occupied) = values.occupied.get(range.clone()) else {
                    return Some("no bits for some objects");
                };
                let mut count = 0;
                for (&bits, &before) in occupied.iter().zip(&values.before[range]) {
                    if before != count {
                        return Some("before is not the running count of occupied");
                    }
                    count += bits.count_ones();
                }
                let last = occupied
                    .last()
                    .map_or(0, |bits| bits >> 1 >> ((objects.len() - 1) % 64));
                if first as usize != words || last != 0 {
                    return Some("bits of other objects");
                }
                words += occupied.len();
                u64::from(count)
            }
        };
        if histories as usize >= starts.len() {
            return Some("no start for some histories");
        }
        for (rank, o) in (0..).zip(objects) {
            let history = values.history(f, rank);
            let belongs = |row| (changes.object.get(row), changes.field.get(row)) == (o, f);
            if !Rows::from(history.clone()).all(belongs) || !changes.time.slice(history).is_sorted()
            {
                return Some("a history is not that of its object, ordered by time");
            }
        }
        let slots = values.slots.len(fields.data_type.get(f)) as u32;
        if let Some(last) = Rows::from(changes.by_field.get(f)).last()
            && last.pos().wrapping_add(values.shift[f.index()]) >= slots
        {
            return Some("values out of their column");
        }
    }
    match (histories as usize + 1, words) == (starts.len(), values.occupied.len()) {
        true => None,
        false => Some("histories without a field"),
    }
}

/// The first rows of a table.
fn rows<R: Row>(count: usize) -> impl Iterator<Item = R> {
    (0..count as u32).map(R::at)
}

/// Does the range of each `K` hold the rows that refer to it?
fn are_ranges<R: Row, K: Row>(column: &Column<R, K>, ranges: &Ranges<K, R>) -> bool {
    let keys = rows::<K>(ranges.offsets().len() - 1);
    ranges.offsets().is_sorted()
        && keys
            .into_iter()
            .all(|k| Rows::from(ranges.get(k)).all(|row| column.get(row) == k))
}

/// Does the list of each `K` hold the rows that refer to it, in order?
fn are_lists<R: Row, K: Row>(column: &Column<R, K>, lists: &Lists<K, R>) -> bool {
    let count = column.as_slice().len();
    let is_right = |k: K| {
        let list = lists.get(k);
        list.is_sorted() && (list.iter()).all(|row| row.index() < count && column.get(*row) == k)
    };
    lists.offsets().is_sorted() && rows::<K>(lists.offsets().len() - 1).all(is_right)
}

fn are_fields<K: Row, F: Row>(fields: &Fields<K, F>) -> bool {
    let is_found = |f: F| fields.find(fields.owner.get(f), fields.name(f)) == Some(f);
    are_ranges(&fields.owner, &fields.by_owner) && rows::<F>(fields.len()).all(is_found)
}

/// Are these the values of the rows in `lists`, in that order?
fn is_copy<K: Row, R: Row, V: Row>(copy: &[V], column: &Column<R, V>, lists: &Lists<K, R>) -> bool {
    let values = lists.rows().iter().map(|&row| column.get(row));
    values.eq(copy.iter().copied())
}

/// What is wrong with the table that finds these names, if anything.
pub(super) fn names<R: Row>(names: &Names<R>) -> Option<&'static str> {
    if names.slots.len() <= names.len() {
        return Some("table has no free slot");
    }
    let mut seen = vec![false; names.len()];
    for &row in names.slots.iter().filter(|&&row| row != EMPTY) {
        match seen.get_mut(row as usize) {
            Some(seen @ false) => *seen = true,
            _ => return Some("position out of range or twice in the table"),
        }
    }
    let is_found = |row: R| names.find(names.get(row)) == Some(row);
    match names.rows().all(|row| seen[row.index()] && is_found(row)) {
        true => None,
        false => Some("a name is not found at its position"),
    }
}
