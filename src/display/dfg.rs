//! `Display` for the directly-follows graph: its edges and its pairs.

use std::fmt::{self, Display, Formatter, Write};

use super::table::{TYPES, Table, span, thousands};
use crate::models::{DFG, Edges, Pairs};

impl Display for DFG {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        // Passing `f` on keeps the width of the format string.
        self.edges().fmt(f)?;
        f.write_char('\n')?;
        self.pairs().fmt(f)
    }
}

impl Display for Edges<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "edges",
            header: ["type", "source", "target", "count", "mean duration"],
            ends: TYPES,
        };
        table.write(f, self.clone(), |edge, _| {
            [
                edge.otype().to_owned(),
                edge.source().to_owned(),
                edge.target().to_owned(),
                thousands(edge.count()),
                span(edge.mean_duration()),
            ]
        })
    }
}

impl Display for Pairs<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "pairs",
            header: [
                "type",
                "activity",
                "participations",
                "starts",
                "ends",
                "divergent",
            ],
            ends: TYPES,
        };
        table.write(f, self.clone(), |pair, _| {
            [
                pair.otype().to_owned(),
                pair.activity().to_owned(),
                thousands(pair.participations()),
                thousands(pair.starts()),
                thousands(pair.ends()),
                if pair.is_divergent() { "yes" } else { "no" }.to_owned(),
            ]
        })
    }
}
