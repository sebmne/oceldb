//! Write the event value columns in the third builder pass.
//!
//! Every event field gets one slot per event of its activity. The slot is
//! the field's block start (`event_fields/start`) plus the event's rank
//! within that activity. A presence bit distinguishes an unset slot from
//! a value such as zero or an empty string.

use super::super::BuildError;
use super::super::catalog::{Catalog, FieldDecls};
use super::super::external::Sorter;
use super::super::findings::Dangling;
use super::super::rows::{EventSlot, EventValueIn};
use super::Pass;
use super::catalogs::mkdir;
use super::columns::{Columns, TYPES};
use super::join::join;
use super::out::write_column;
use super::records::Records;
use crate::store::column::NONE;

/// Resolves assignments and emits field starts and typed slot columns.
///
/// A repeated assignment resolves to the same typed slot as the first,
/// so the sorted stream exposes duplicates as adjacent rows.
pub(super) fn write(
    pass: &mut Pass<'_>,
    values: Sorter<EventValueIn>,
    events: &Records,
    fields: &FieldDecls,
    names: &Catalog,
) -> Result<(), BuildError> {
    let layout = Layout::new(fields, &events.per_owner)?;
    let slots = resolve(pass, values, events, fields, names, &layout)?;
    write_columns(pass, slots, names, layout.slots)?;
    write_column(&pass.dir.join("event_fields").join("start"), &layout.start)?;
    Ok(())
}

/// Where each field's block of slots starts.
struct Layout {
    /// Stored position of each declaration.
    stored: Vec<u32>,
    /// First slot of each field, in stored order.
    start: Vec<u32>,
    /// Slots per data type.
    slots: [u32; TYPES],
}

impl Layout {
    /// Reserves each field's entire owner range and checks per-type slot capacity.
    fn new(fields: &FieldDecls, events_per_activity: &[u32]) -> Result<Self, BuildError> {
        let (order, stored) = fields.order();
        let mut slots = [0u32; TYPES];
        let mut start = Vec::with_capacity(order.len());
        for &i in &order {
            let t = fields.data_type[i] as usize;
            start.push(slots[t]);
            slots[t] = slots[t]
                .checked_add(events_per_activity[fields.owner[i] as usize])
                .filter(|&n| n < NONE)
                .ok_or(BuildError::CapacityExceeded)?;
        }
        Ok(Self {
            stored,
            start,
            slots,
        })
    }
}

/// Resolves each value's event and field, checks its type, and returns
/// the values sorted by (type, slot, input).
fn resolve(
    pass: &mut Pass<'_>,
    values: Sorter<EventValueIn>,
    events: &Records,
    fields: &FieldDecls,
    names: &Catalog,
    layout: &Layout,
) -> Result<Sorter<EventSlot>, BuildError> {
    let text = pass.text;
    let mut by_slot = pass.sorter::<EventSlot>("slots");
    let mut dangling = Dangling::new(pass.skip_invalid);
    let spill = &mut *pass.spill;
    join(
        values.finish(spill)?,
        |r| r.event,
        &events.table,
        text,
        |r, id| {
            let name = &names.names[r.name as usize];
            let Some(id) = id else {
                let event = text.get(r.event);
                return dangling.add(r.seq, event.clone(), || {
                    format!("value of event {event:?} for {name:?}")
                });
            };
            let decl = fields
                .get(id.owner, name)
                .ok_or_else(|| BuildError::UnknownField(name.clone()))?;
            if r.value.data_type() != fields.data_type[decl] {
                return Err(BuildError::TypeMismatch(name.clone()));
            }
            let row = EventSlot {
                slot: layout.start[layout.stored[decl] as usize] + id.rank,
                data_type: r.value.data_type,
                seq: r.seq,
                event: r.event,
                name: r.name,
                _pad: 0,
                value: r.value,
            };
            Ok(by_slot.push(row, spill)?)
        },
    )?;
    dangling.report(&mut pass.found.dangling);
    Ok(by_slot)
}

/// Writes `event_values/`. Two values for one slot are an error, or the first
/// one counts if invalid input is skipped.
fn write_columns(
    pass: &mut Pass<'_>,
    slots: Sorter<EventSlot>,
    names: &Catalog,
    total: [u32; TYPES],
) -> Result<(), BuildError> {
    let mut columns = Columns::create(&mkdir(pass.dir, "event_values")?)?;
    let mut rows = slots.finish(pass.spill)?;
    let mut last = None;
    while let Some(r) = rows.next_row()? {
        if last == Some((r.data_type, r.slot)) {
            let event = pass.text.get(r.event);
            let field = names.names[r.name as usize].clone();
            if pass.skip_invalid {
                pass.found
                    .duplicate_values
                    .add(|| format!("event {event:?} has another value for {field:?}"));
                continue;
            }
            return Err(BuildError::DuplicateValue(event, field));
        }
        last = Some((r.data_type, r.slot));
        columns.set(r.data_type as usize, r.slot, &r.value, pass.text)?;
    }
    columns.finish(total)?;
    Ok(())
}
