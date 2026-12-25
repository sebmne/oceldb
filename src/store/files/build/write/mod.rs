//! Turn input streams into a complete column store.
//!
//! 1. [`records`] assigns positions and owner-local ranks, builds name
//!    indexes and writes hash-sorted ID tables for the [`join`] pass.
//! 2. [`edges`] resolves each endpoint, writes occurrences in forward
//!    order and sorts them by the opposite endpoint for reverse traversal.
//! 3. [`event_values`] assigns one slot per event and declared field.
//! 4. [`histories`] groups object assignments and indexes their time ranges.
//!
//! Large columns are written sequentially. The caller supplies an empty
//! directory and publishes it only after this module writes the manifest.

mod catalogs;
mod columns;
mod edges;
mod event_values;
mod histories;
mod index;
mod join;
mod out;
mod records;

use std::fs;
use std::path::Path;

use super::external::{Frozen, Row, Sorter, Spill};
use super::input::{Input, Rows};
use super::{BuildError, Findings};
use crate::store::column::NONE;
use crate::store::files::MANIFEST;

/// What every pass needs: where to write, the strings, and room to sort.
struct Pass<'a> {
    dir: &'a Path,
    text: &'a Frozen,
    spill: &'a mut Spill,
    /// Memory for one sorter.
    budget: usize,
    /// Leave out dangling references and second event values.
    skip_invalid: bool,
    /// What the passes found.
    found: Findings,
}

impl Pass<'_> {
    /// Creates a pass-local sorter with a share of the overall buffer budget.
    fn sorter<T: Row>(&self, name: &'static str) -> Sorter<T> {
        Sorter::new(name, self.budget)
    }
}

/// Writes the store for `input` into the empty directory `dir`.
pub(super) fn write(input: Input, dir: &Path) -> Result<Findings, BuildError> {
    let Input {
        memory,
        skip_invalid,
        mut spill,
        heap,
        mut rows,
        activities,
        otypes,
        event_fields,
        object_fields,
        field_names,
        link_qualifiers,
        relation_qualifiers,
    } = input;
    if rows.most() >= u64::from(NONE) {
        return Err(BuildError::CapacityExceeded);
    }
    let budget = memory / 4;
    for buffer in rows.buffers() {
        buffer.set_budget(budget);
    }
    let text = heap.freeze(&mut spill)?;
    let mut pass = Pass {
        dir,
        text: &text,
        spill: &mut spill,
        budget,
        skip_invalid,
        found: Findings::default(),
    };
    let Rows {
        events,
        objects,
        links,
        relations,
        event_values,
        object_values,
    } = rows;

    let events = records::events(&mut pass, events, &activities)?;
    let objects = records::objects(&mut pass, objects, &otypes)?;
    records::shared_ids(&mut pass, &events, &objects)?;

    let qualifiers = catalogs::Qualifiers::merge(&link_qualifiers, &relation_qualifiers);
    edges::write(
        &mut pass,
        links,
        &edges::LINKS,
        &events,
        &objects,
        &qualifiers.of_links,
    )?;
    edges::write(
        &mut pass,
        relations,
        &edges::RELATIONS,
        &objects,
        &objects,
        &qualifiers.of_relations,
    )?;
    catalogs::names(dir, "qualifiers", &qualifiers.names.strs())?;

    catalogs::fields(dir, "event_fields", &event_fields, &activities)?;
    event_values::write(
        &mut pass,
        event_values,
        &events,
        &event_fields,
        &field_names,
    )?;
    catalogs::fields(dir, "object_fields", &object_fields, &otypes)?;
    histories::write(
        &mut pass,
        object_values,
        &objects,
        &object_fields,
        &field_names,
    )?;

    fs::write(dir.join("manifest"), MANIFEST)?;
    Ok(pass.found)
}
