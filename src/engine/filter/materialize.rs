//! Copy retained records in snapshot order so query encounter order cannot
//! change timestamp ties, parallel edges or the order of object changes.

use super::Masks;
use crate::store::Snapshot;
use crate::{BuildError, OCEL, OCELBuilder, Timestamp};

pub(super) fn build(store: &Snapshot, masks: &Masks) -> Result<OCEL, BuildError> {
    let mut builder = declarations(store);
    if !masks.objects.is_empty() {
        builder = copy_objects(builder, store, masks);
    }
    if !masks.events.is_empty() {
        builder = copy_events(builder, store, masks);
    }
    builder.build()
}

// Declare even empty types and activities before their first surviving use.
fn declarations(store: &Snapshot) -> OCELBuilder {
    let mut builder = OCEL::builder();
    for activity in store.activities() {
        let name = store.activity_name(activity);
        builder = builder.activity(name);
        for field in store.event_fields_of(activity) {
            builder = builder.event_field(
                name,
                store.event_field_name(field),
                store.event_field_type(field),
            );
        }
    }
    for otype in store.otypes() {
        let name = store.otype_name(otype);
        builder = builder.otype(name);
        for field in store.object_fields_of(otype) {
            builder = builder.object_field(
                name,
                store.object_field_name(field),
                store.object_field_type(field),
            );
        }
    }
    builder
}

fn copy_objects(mut builder: OCELBuilder, store: &Snapshot, masks: &Masks) -> OCELBuilder {
    for object in store.objects().filter(|&key| masks.objects.contains(key)) {
        let id = store.object_id(object);
        let otype = store.otype_of(object);
        builder = builder.object(id, store.otype_name(otype));

        let rank = store.object_rank(object);
        for field in store.object_fields_of(otype) {
            for (time, value) in store.history(field, rank) {
                builder = builder.object_value(id, store.object_field_name(field), time, value);
            }
        }

        // Visit each occurrence once, including self-loops.
        for (relation, _, target) in store.relations_from(object) {
            if masks.objects.contains(target) {
                builder = builder.relation(
                    id,
                    store.object_id(target),
                    store.relation_qualifier(relation),
                );
            }
        }
    }
    builder
}

fn copy_events(mut builder: OCELBuilder, store: &Snapshot, masks: &Masks) -> OCELBuilder {
    let copy_links = !masks.objects.is_empty();
    for event in store.events().filter(|&key| masks.events.contains(key)) {
        let id = store.event_id(event);
        let activity = store.activity_of(event);
        let time = Timestamp::from_unix_micros(store.time(event));
        builder = builder.event(id, store.activity_name(activity), time);

        let rank = store.event_rank(event);
        for field in store.event_fields_of(activity) {
            if let Some(value) = store.event_value(field, rank) {
                builder = builder.event_value(id, store.event_field_name(field), value);
            }
        }

        if !copy_links {
            continue;
        }
        for (link, _, object) in store.links_of_event(event) {
            if masks.objects.contains(object) {
                builder = builder.link(id, store.object_id(object), store.link_qualifier(link));
            }
        }
    }
    builder
}
