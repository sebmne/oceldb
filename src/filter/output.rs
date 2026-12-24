//! Hand a part of a log to the builder.
//!
//! All records are added in the order of the log. So events at the same
//! time, parallel links and values with the same time keep their order.

use crate::algebra::{Log, Sublog};
use crate::{OCEL, OCELBuilder};

pub(super) fn builder(log: &Log, left: &Sublog) -> OCELBuilder {
    let builder = declarations(OCEL::builder(), log);
    events(objects(builder, log, left), log, left)
}

/// Every activity and object type stays declared, even without records.
fn declarations(mut builder: OCELBuilder, log: &Log) -> OCELBuilder {
    let fields = &log.event_fields;
    for a in log.activities.iter() {
        let activity = log.activity_name(a);
        builder = builder.activity(activity);
        for f in fields.owner.fibre(a) {
            builder = builder.event_field(activity, fields.name(f), fields.data_type.of(f));
        }
    }
    let fields = &log.object_fields;
    for t in log.otypes.iter() {
        let otype = log.otype_name(t);
        builder = builder.otype(otype);
        for f in fields.owner.fibre(t) {
            builder = builder.object_field(otype, fields.name(f), fields.data_type.of(f));
        }
    }
    builder
}

fn objects(mut builder: OCELBuilder, log: &Log, left: &Sublog) -> OCELBuilder {
    let fields = &log.object_fields;
    for o in left.objects.iter() {
        let (id, otype) = (log.object_id(o), log.otype(o));
        builder = builder.object(id, log.otype_name(otype));
        for f in fields.owner.fibre(otype) {
            for h in log.history(o, f).iter() {
                builder = builder.object_value(id, fields.name(f), log.at(h), log.object_value(h));
            }
        }
    }
    for r in left.relations.iter() {
        let (source, target) = (log.object_id(log.source(r)), log.object_id(log.target(r)));
        let qualifier = log.relation_qualifier(r).map(|q| log.qualifier_name(q));
        builder = builder.relation(source, target, qualifier);
    }
    builder
}

fn events(mut builder: OCELBuilder, log: &Log, left: &Sublog) -> OCELBuilder {
    let fields = &log.event_fields;
    for e in left.events.iter() {
        let (id, activity) = (log.event_id(e), log.activity(e));
        builder = builder.event(id, log.activity_name(activity), log.time(e));
        for f in fields.owner.fibre(activity) {
            if let Some(value) = log.event_value(e, f) {
                builder = builder.event_value(id, fields.name(f), value);
            }
        }
    }
    for l in left.links.iter() {
        let (event, object) = (log.event_id(log.event(l)), log.object_id(log.object(l)));
        let qualifier = log.link_qualifier(l).map(|q| log.qualifier_name(q));
        builder = builder.link(event, object, qualifier);
    }
    builder
}
