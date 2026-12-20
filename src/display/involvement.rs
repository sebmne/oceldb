//! `Display` for how activities involve object types.

use std::fmt::{self, Display, Formatter};

use super::table::{TYPES, Table, thousands};
use crate::models::Involvements;

impl Display for Involvements {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "involvements",
            header: [
                "type",
                "activity",
                "participations",
                "related",
                "convergent",
                "deficient",
                "divergent",
            ],
            ends: TYPES,
        };
        table.write(f, self.iter(), |(otype, activity, of), _| {
            [
                otype.to_owned(),
                activity.to_owned(),
                thousands(of.participations()),
                thousands(of.related_events()),
                thousands(of.convergent_events()),
                thousands(of.deficient_events()),
                thousands(of.divergent_events()),
            ]
        })
    }
}
