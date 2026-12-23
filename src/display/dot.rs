//! Graphs in the DOT language of [Graphviz](https://graphviz.org), for
//! drawing a model.
//!
//! Graphviz lays the graph out, which oceldb does not try to do itself.
//! The text names every node by a number, so any name is safe.

use std::collections::BTreeSet;
use std::fmt::Write;

use rapidhash::RapidHashMap;

use super::table::thousands;
use crate::models::DFG;

/// The colors of object types, in the order of their names. They repeat
/// after the last one.
const COLORS: [&str; 10] = [
    "#4e79a7", "#f28e2b", "#e15759", "#76b7b2", "#59a14f", "#edc948", "#b07aa1", "#ff9da7",
    "#9c755f", "#79706e",
];

const FONT: &str = "fontname=\"Helvetica\"";

impl DFG {
    /// Returns the graph in the DOT language of [Graphviz](https://graphviz.org).
    ///
    /// Activities are boxes. Each object type has a color, its own start
    /// and end, and an edge for each step its objects take. An edge is the
    /// thicker the more often it was taken, and its label says how often.
    ///
    /// ```
    /// use oceldb::discovery::DirectlyFollowsMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// let ocel = OCEL::builder()
    ///     .object("o1", "order")
    ///     .event("e1", "place", Timestamp::from_unix_micros(0))
    ///     .event("e2", "pay", Timestamp::from_unix_micros(5))
    ///     .link("e1", "o1", None)
    ///     .link("e2", "o1", None)
    ///     .build()?;
    ///
    /// let dot = DirectlyFollowsMiner::new().mine(&ocel).to_dot();
    /// assert!(dot.starts_with("digraph"));
    /// assert!(dot.contains("label=\"place\""));
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn to_dot(&self) -> String {
        let mut activities: RapidHashMap<&str, usize> = RapidHashMap::default();
        let mut otypes: BTreeSet<&str> = BTreeSet::new();
        for pair in self.pairs() {
            let next = activities.len();
            activities.entry(pair.activity()).or_insert(next);
            otypes.insert(pair.otype());
        }
        let otypes: Vec<&str> = otypes.into_iter().collect();
        let color = |otype: &str| color(otypes.binary_search(&otype).unwrap_or(0));
        // The heaviest edge, also counting starts and ends.
        let heaviest = self
            .edges()
            .map(|edge| edge.count())
            .chain(self.pairs().flat_map(|pair| [pair.starts(), pair.ends()]))
            .max()
            .unwrap_or(1)
            .max(1);
        let width = |count: u64| 1.0 + 4.0 * count as f64 / heaviest as f64;
        // Graphviz keeps heavy edges short and straight, so the main flow
        // runs in a line.
        let weight = |count: u64| 1 + 9 * count / heaviest;

        let mut dot = String::from("digraph DFG {\n");
        // From left to right. Edges leave and enter at the sides, and the
        // nodes keep some distance, so labels have room.
        let _ = writeln!(
            dot,
            "  rankdir=LR; nodesep=0.35; ranksep=0.6; splines=true;"
        );
        let _ = writeln!(dot, "  node [{FONT} fontsize=11 margin=\"0.15,0.06\"];");
        let _ = writeln!(dot, "  edge [{FONT} fontsize=9 arrowsize=0.7];");
        let mut names: Vec<(&str, usize)> = activities.iter().map(|(&n, &i)| (n, i)).collect();
        names.sort_unstable_by_key(|&(_, i)| i);
        for (name, i) in names {
            let _ = writeln!(
                dot,
                "  a{i} [label={} shape=box style=\"rounded,filled\" fillcolor=\"#f5f5f5\"];",
                quote(name)
            );
        }
        for (t, otype) in otypes.iter().enumerate() {
            let c = color(otype);
            let _ = writeln!(
                dot,
                "  s{t} [label={} shape=ellipse style=filled fillcolor=\"{c}\" fontcolor=white];",
                quote(otype)
            );
            let _ = writeln!(
                dot,
                "  e{t} [label=\"\" shape=doublecircle width=0.2 style=filled fillcolor=\"{c}\" color=\"{c}\"];"
            );
        }
        let mut arc = |from: String, to: String, otype: &str, count: u64| {
            let _ = writeln!(
                dot,
                "  {from} -> {to} [color=\"{}\" fontcolor=\"{}\" penwidth={:.2} weight={} label={}];",
                color(otype),
                color(otype),
                width(count),
                weight(count),
                quote(&thousands(count))
            );
        };
        for pair in self.pairs() {
            let (a, t) = (
                activities[pair.activity()],
                otypes.binary_search(&pair.otype()),
            );
            let t = t.unwrap_or(0);
            if pair.starts() > 0 {
                arc(
                    format!("s{t}"),
                    format!("a{a}"),
                    pair.otype(),
                    pair.starts(),
                );
            }
            if pair.ends() > 0 {
                arc(format!("a{a}"), format!("e{t}"), pair.otype(), pair.ends());
            }
        }
        for edge in self.edges() {
            let (a, b) = (activities[edge.source()], activities[edge.target()]);
            arc(format!("a{a}"), format!("a{b}"), edge.otype(), edge.count());
        }
        dot.push_str("}\n");
        dot
    }
}

fn color(otype: usize) -> &'static str {
    COLORS[otype % COLORS.len()]
}

/// A quoted DOT string.
fn quote(text: &str) -> String {
    let text = text
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    format!("\"{text}\"")
}
