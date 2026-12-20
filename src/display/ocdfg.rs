//! `Display` for the directly-follows graph: its edges and its pairs.

use std::fmt::{self, Display, Formatter};

use super::table::{TYPES, Table, span, thousands};
use crate::discovery::OCDFG;

impl Display for OCDFG {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "edges",
            header: ["type", "source", "target", "count", "mean duration"],
            ends: TYPES,
        };
        table.write(f, self.edges(), |edge, _| {
            [
                edge.otype().name().to_owned(),
                edge.source().name().to_owned(),
                edge.target().name().to_owned(),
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
                pair.otype().name().to_owned(),
                pair.activity().name().to_owned(),
                thousands(pair.participations()),
                thousands(pair.starts()),
                thousands(pair.ends()),
                thousands(pair.convergent_events()),
                thousands(pair.deficient_events()),
                thousands(pair.divergent_events()),
            ]
        })
    }
}
