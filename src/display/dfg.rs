//! `Display` for the directly-follows graph: its edges and its pairs.

use std::fmt::{self, Display, Formatter};

use super::table::{TYPES, Table, span, thousands};
use crate::models::DFG;

impl Display for DFG {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "edges",
            header: ["type", "source", "target", "count", "mean duration"],
            ends: TYPES,
        };
        table.write(f, self.edges(), |edge, _| {
            [
                edge.otype().to_owned(),
                edge.source().to_owned(),
                edge.target().to_owned(),
                thousands(edge.count()),
                span(edge.mean_duration()),
            ]
        })?;
        f.write_str("\n")?;
        let table = Table {
            title: "pairs",
            header: [
                "type",
                "activity",
                "participations",
                "starts",
                "ends",
                "convergent",
                "deficient",
                "divergent",
            ],
            ends: TYPES,
        };
        table.write(f, self.pairs(), |pair, _| {
            [
                pair.otype().to_owned(),
                pair.activity().to_owned(),
                thousands(pair.involvement().participations()),
                thousands(pair.starts()),
                thousands(pair.ends()),
                thousands(pair.involvement().convergent_events()),
                thousands(pair.involvement().deficient_events()),
                thousands(pair.involvement().divergent_events()),
            ]
        })
    }
}
