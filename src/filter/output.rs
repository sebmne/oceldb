//! Hand a part of a log to the builder.
//!
//! All records are added in the order of the log. So events at the same
//! time, parallel links and values with the same time keep their order.

use crate::engine::Sublog;
use crate::store::{Row, Rows, Store};
use crate::{OCEL, OCELBuilder};

pub(super) fn builder(store: &Store, left: &Sublog) -> OCELBuilder {
    let builder = declarations(OCEL::builder(), store);
    let builder = relations(objects(builder, store, left), store, left);
    links(events(builder, store, left), store, left)
}

/// Every activity and object type stays declared, even without records.
fn declarations(mut builder: OCELBuilder, store: &Store) -> OCELBuilder {
    let fields = &store.event_fields;
    for row in store.activities.rows() {
        let activity = store.activities.get(row);
        builder = builder.activity(activity);
        for f in Rows::from(fields.by_owner.get(row)) {
            builder = builder.event_field(activity, fields.name(f), fields.data_type.get(f));
        }
    }
    let fields = &store.object_fields;
    for row in store.otypes.rows() {
        let otype = store.otypes.get(row);
        builder = builder.otype(otype);
        for f in Rows::from(fields.by_owner.get(row)) {
            builder = builder.object_field(otype, fields.name(f), fields.data_type.get(f));
        }
    }
    builder
}

fn objects(mut builder: OCELBuilder, store: &Store, left: &Sublog) -> OCELBuilder {
    let (objects, fields) = (&store.objects, &store.object_fields);
    for o in left.objects.iter().map(Row::at) {
        let (id, otype) = (objects.id.get(o), objects.otype.get(o));
        builder = builder.object(id, store.otypes.get(otype));
        for f in Rows::from(fields.by_owner.get(otype)) {
            for change in Rows::from(store.history(o, f)) {
                let (time, value) = (
                    store.changes.time.get(change),
                    store.changed_value(change, f),
                );
                builder = builder.object_value(id, fields.name(f), time, value);
            }
        }
    }
    builder
}

fn relations(mut builder: OCELBuilder, store: &Store, left: &Sublog) -> OCELBuilder {
    let (ids, relations) = (&store.objects.id, &store.relations);
    for r in left.relations.iter().map(Row::at) {
        let (source, target) = (relations.source.get(r), relations.target.get(r));
        let qualifier = relations.qualifier.get(r).map(|q| store.qualifiers.get(q));
        builder = builder.relation(ids.get(source), ids.get(target), qualifier);
    }
    builder
}

fn events(mut builder: OCELBuilder, store: &Store, left: &Sublog) -> OCELBuilder {
    let (events, fields) = (&store.events, &store.event_fields);
    for e in left.events.iter().map(Row::at) {
        let (id, activity) = (events.id.get(e), events.activity.get(e));
        builder = builder.event(id, store.activities.get(activity), events.time.get(e));
        for f in Rows::from(fields.by_owner.get(activity)) {
            if let Some(value) = store.event_value(e, f) {
                builder = builder.event_value(id, fields.name(f), value);
            }
        }
    }
    builder
}

fn links(mut builder: OCELBuilder, store: &Store, left: &Sublog) -> OCELBuilder {
    let links = &store.links;
    for l in left.links.iter().map(Row::at) {
        let event = store.events.id.get(links.event.get(l));
        let object = store.objects.id.get(links.object.get(l));
        let qualifier = links.qualifier.get(l).map(|q| store.qualifiers.get(q));
        builder = builder.link(event, object, qualifier);
    }
    builder
}
