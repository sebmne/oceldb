//! The tables of a log. Each field is a column, or finds rows by a column.

use std::ops::Range;

use super::column::{Column, Lists, Ranges};
use super::mapped::{Mapped, Strings};
use super::names::Names;
use super::row::*;
use crate::{DataType, EffectiveTime, Timestamp};

/// The events, sorted by time.
pub(crate) struct Events {
    pub(crate) id: Names<EventRow>,
    pub(crate) time: Column<EventRow, Timestamp>,
    pub(crate) activity: Column<EventRow, ActivityRow>,
    pub(crate) by_activity: Lists<ActivityRow, EventRow>,
}

/// The objects, sorted by type.
pub(crate) struct Objects {
    pub(crate) id: Names<ObjectRow>,
    pub(crate) otype: Column<ObjectRow, OTypeRow>,
    pub(crate) by_otype: Ranges<OTypeRow, ObjectRow>,
}

/// The links between events and objects, sorted by event.
pub(crate) struct Links {
    pub(crate) event: Column<LinkRow, EventRow>,
    pub(crate) object: Column<LinkRow, ObjectRow>,
    pub(crate) qualifier: Column<LinkRow, Option<QualifierRow>>,
    pub(crate) by_event: Ranges<EventRow, LinkRow>,
    pub(crate) by_object: Lists<ObjectRow, LinkRow>,
    /// The event of each link in `by_object`, so that reading the events of
    /// an object does not jump through memory. The links of one object are
    /// sorted by it, and so by time.
    pub(crate) event_by_object: Mapped<EventRow>,
}

impl Links {
    /// The links of an event.
    #[inline]
    pub(crate) fn of_event(&self, event: EventRow) -> Pairs<'_, LinkRow, EventRow> {
        Pairs::same(self.by_event.get(event), event)
    }

    /// The links of an object, each with its event.
    #[inline]
    pub(crate) fn of_object(&self, object: ObjectRow) -> Pairs<'_, LinkRow, EventRow> {
        let links = &self.by_object;
        Pairs::each(links.places(object), links.rows(), &self.event_by_object)
    }

    /// The event of each link of an object.
    #[inline]
    pub(crate) fn events_of(&self, object: ObjectRow) -> &[EventRow] {
        let Range { start, end } = self.by_object.places(object);
        &self.event_by_object[start as usize..end as usize]
    }
}

/// The relations between two objects, sorted by source.
pub(crate) struct Relations {
    pub(crate) source: Column<RelationRow, ObjectRow>,
    pub(crate) target: Column<RelationRow, ObjectRow>,
    pub(crate) qualifier: Column<RelationRow, Option<QualifierRow>>,
    pub(crate) by_source: Ranges<ObjectRow, RelationRow>,
    pub(crate) by_target: Lists<ObjectRow, RelationRow>,
    /// The source of each relation in `by_target`.
    pub(crate) source_by_target: Mapped<ObjectRow>,
}

impl Relations {
    /// The relations from an object to others, each with its source.
    #[inline]
    pub(crate) fn of_source(&self, object: ObjectRow) -> Pairs<'_, RelationRow, ObjectRow> {
        Pairs::same(self.by_source.get(object), object)
    }

    /// The relations from others to an object, each with its source.
    #[inline]
    pub(crate) fn of_target(&self, object: ObjectRow) -> Pairs<'_, RelationRow, ObjectRow> {
        let relations = &self.by_target;
        Pairs::each(
            relations.places(object),
            relations.rows(),
            &self.source_by_target,
        )
    }
}

/// The declared fields `F` of all activities or of all object types `K`,
/// sorted by the activity or the type.
pub(crate) struct Fields<K: Row, F> {
    pub(crate) owner: Column<F, K>,
    pub(crate) by_owner: Ranges<K, F>,
    pub(crate) data_type: Column<F, DataType>,
    /// Only the fields of one owner have different names.
    pub(super) names: Strings,
}

impl<K: Row, F: Row> Fields<K, F> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.names.len()
    }

    #[inline]
    pub(crate) fn name(&self, field: F) -> &str {
        self.names.get(field.pos())
    }

    /// The field with this name. An owner has few of them, so reading them
    /// all is faster than a hash table.
    #[inline(always)]
    pub(crate) fn find(&self, owner: K, name: &str) -> Option<F> {
        Rows::from(self.by_owner.get(owner)).find(|&field| self.name(field) == name)
    }
}

/// The values that fields of objects get over time, sorted by field, object
/// and time.
pub(crate) struct Changes {
    pub(crate) object: Column<ChangeRow, ObjectRow>,
    pub(crate) field: Column<ChangeRow, ObjectFieldRow>,
    pub(crate) time: Column<ChangeRow, EffectiveTime>,
    pub(crate) by_field: Ranges<ObjectFieldRow, ChangeRow>,
}

impl Changes {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.time.as_slice().len()
    }
}
