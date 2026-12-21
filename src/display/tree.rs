//! `Display` for a process tree: its notation and the types of its leaves.

use std::fmt::{self, Display, Formatter};

use super::table::{TYPES, Table, thousands};
use crate::models::ProcessTree;

impl Display for ProcessTree {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}", self.notation())?;
        let types: Vec<_> = self
            .leaves()
            .filter_map(|leaf| leaf.activity().map(|activity| (activity, leaf)))
            .flat_map(|(activity, leaf)| leaf.types().map(move |(otype, of)| (activity, otype, of)))
            .collect();
        if types.is_empty() {
            return Ok(());
        }
        let table = Table {
            title: "types",
            header: [
                "activity",
                "type",
                "participations",
                "convergent",
                "deficient",
                "divergent",
            ],
            ends: TYPES,
        };
        table.write(f, types.into_iter(), |(activity, otype, of), _| {
            [
                activity.to_owned(),
                otype.to_owned(),
                thousands(of.participations()),
                thousands(of.convergent_events()),
                thousands(of.deficient_events()),
                thousands(of.divergent_events()),
            ]
        })
    }
}
