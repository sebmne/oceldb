//! Counts which activities follow each other directly.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, LargeStringArray, RecordBatch};
use rapidhash::RapidHashMap;

use crate::store::{ActivityRow, OTypeRow, Row};
use crate::{OCEL, OType};

/// An arrow of the graph. No source means that a trace starts at the target,
/// and no target that it ends at the source.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Arrow {
    source: Option<ActivityRow>,
    target: Option<ActivityRow>,
}

/// How many times the objects of a type follow an arrow.
struct Count {
    otype: OTypeRow,
    arrow: Arrow,
    count: i64,
}

pub(crate) fn directly_follows(ocel: &OCEL) -> RecordBatch {
    let counts: Vec<_> = ocel.otypes().flat_map(count).collect();
    let store = &ocel.store;
    let activities = |of: fn(&Arrow) -> Option<ActivityRow>| -> ArrayRef {
        let names = counts
            .iter()
            .map(|c| Some(store.activities.get(of(&c.arrow)?)));
        Arc::new(names.collect::<LargeStringArray>())
    };
    let otypes = counts.iter().map(|c| store.otypes.get(c.otype));
    let columns: [(_, ArrayRef, _); 4] = [
        (
            "otype",
            Arc::new(LargeStringArray::from_iter_values(otypes)),
            false,
        ),
        ("source", activities(|arrow| arrow.source), true),
        ("target", activities(|arrow| arrow.target), true),
        (
            "count",
            Arc::new(Int64Array::from_iter_values(counts.iter().map(|c| c.count))),
            false,
        ),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).expect("all columns have the same length")
}

/// The arrows for the objects of one type, in the order of the activities.
fn count(otype: OType<'_>) -> Vec<Count> {
    let mut counts: RapidHashMap<Arrow, i64> = RapidHashMap::default();
    for object in otype.objects() {
        let mut source = None;
        for event in object.trace() {
            let target = Some(event.activity().row);
            *counts.entry(Arrow { source, target }).or_default() += 1;
            source = target;
        }
        if source.is_some() {
            let target = None;
            *counts.entry(Arrow { source, target }).or_default() += 1;
        }
    }
    let otype = otype.row;
    let counts = counts.into_iter().map(|(arrow, count)| Count {
        otype,
        arrow,
        count,
    });
    let mut counts: Vec<_> = counts.collect();
    counts.sort_unstable_by_key(|c| [c.arrow.source, c.arrow.target].map(|a| a.map(Row::pos)));
    counts
}
