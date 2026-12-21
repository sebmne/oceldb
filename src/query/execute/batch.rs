//! Materialize one group of Arrow columns per output role. The batch
//! owns its buffers and never borrows the memory-mapped store.

use std::sync::Arc;

use arrow_array::builder::{LargeStringBuilder, TimestampMicrosecondBuilder, UInt32Builder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::ArrowError;

use super::{Cursor, Record};
use crate::query::logical::Sort;
use crate::query::physical::Output;
use crate::store::Snapshot;

pub(super) struct Batch<'a> {
    groups: Vec<(&'a Output<'a>, Columns)>,
}

impl<'a> Batch<'a> {
    pub(super) fn new(outputs: &'a [Output<'a>], occurrence_ids: bool) -> Self {
        Self {
            groups: outputs
                .iter()
                .map(|o| (o, Columns::new(o.sort, occurrence_ids)))
                .collect(),
        }
    }

    /// A scan with no remaining instructions outputs only its root role.
    pub(super) fn push_root(&mut self, store: &Snapshot, record: Record) {
        self.groups[0].1.push(store, record);
    }

    pub(super) fn push(&mut self, cursor: &Cursor<'_>) {
        for (output, columns) in &mut self.groups {
            columns.push(cursor.store, cursor.get(output.role));
        }
    }

    pub(super) fn finish(self) -> Result<RecordBatch, ArrowError> {
        let mut columns = Vec::new();
        for (output, group) in self.groups {
            group.finish(|field, array, nullable| {
                let name = match output.name {
                    Some(prefix) => format!("{prefix}.{field}"),
                    None => field.to_owned(),
                };
                columns.push((name, array, nullable));
            });
        }
        RecordBatch::try_from_iter_with_nullable(columns)
    }
}

enum Columns {
    Events {
        id: LargeStringBuilder,
        activity: LargeStringBuilder,
        time: TimestampMicrosecondBuilder,
    },
    Objects {
        id: LargeStringBuilder,
        otype: LargeStringBuilder,
    },
    Edges {
        names: [&'static str; 2],
        from: LargeStringBuilder,
        to: LargeStringBuilder,
        qualifier: LargeStringBuilder,
        occurrence: Option<UInt32Builder>,
    },
}

impl Columns {
    fn new(sort: Sort, occurrence_ids: bool) -> Self {
        match sort {
            Sort::Event => Self::Events {
                id: LargeStringBuilder::new(),
                activity: LargeStringBuilder::new(),
                time: TimestampMicrosecondBuilder::new().with_timezone("UTC"),
            },
            Sort::Object => Self::Objects {
                id: LargeStringBuilder::new(),
                otype: LargeStringBuilder::new(),
            },
            Sort::Link | Sort::Relation => Self::Edges {
                names: if sort == Sort::Link {
                    ["event", "object"]
                } else {
                    ["source", "target"]
                },
                from: LargeStringBuilder::new(),
                to: LargeStringBuilder::new(),
                qualifier: LargeStringBuilder::new(),
                occurrence: occurrence_ids.then(UInt32Builder::new),
            },
        }
    }

    fn push(&mut self, store: &Snapshot, record: Record) {
        match (self, record) {
            (Self::Events { id, activity, time }, Record::Event(e)) => {
                id.append_value(store.event_id(e));
                activity.append_value(store.activity_name(store.activity_of(e)));
                time.append_value(store.time(e));
            }
            (Self::Objects { id, otype }, Record::Object(o)) => {
                id.append_value(store.object_id(o));
                otype.append_value(store.otype_name(store.otype_of(o)));
            }
            (
                Self::Edges {
                    from,
                    to,
                    qualifier,
                    occurrence,
                    ..
                },
                Record::Link(l, e, o),
            ) => {
                from.append_value(store.event_id(e));
                to.append_value(store.object_id(o));
                qualifier.append_option(store.link_qualifier(l));
                if let Some(ids) = occurrence {
                    ids.append_value(l.pos());
                }
            }
            (
                Self::Edges {
                    from,
                    to,
                    qualifier,
                    occurrence,
                    ..
                },
                Record::Relation(r, s, t),
            ) => {
                from.append_value(store.object_id(s));
                to.append_value(store.object_id(t));
                qualifier.append_option(store.relation_qualifier(r));
                if let Some(ids) = occurrence {
                    ids.append_value(r.pos());
                }
            }
            _ => unreachable!("the final step fixes the result sort"),
        }
    }

    fn finish(mut self, mut append: impl FnMut(&str, ArrayRef, bool)) {
        // Declare nullability even when the result contains no nulls or no rows.
        match &mut self {
            Self::Events { id, activity, time } => {
                append("id", Arc::new(id.finish()), false);
                append("activity", Arc::new(activity.finish()), false);
                append("time", Arc::new(time.finish()), false);
            }
            Self::Objects { id, otype } => {
                append("id", Arc::new(id.finish()), false);
                append("otype", Arc::new(otype.finish()), false);
            }
            Self::Edges {
                names,
                from,
                to,
                qualifier,
                occurrence,
            } => {
                append(names[0], Arc::new(from.finish()), false);
                append(names[1], Arc::new(to.finish()), false);
                append("qualifier", Arc::new(qualifier.finish()), true);
                if let Some(ids) = occurrence {
                    append("occurrence_id", Arc::new(ids.finish()), false);
                }
            }
        }
    }
}
