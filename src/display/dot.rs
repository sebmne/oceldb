//! Graphs in the DOT language of [Graphviz](https://graphviz.org), for
//! drawing a model.
//!
//! Graphviz lays the graph out, which oceldb does not try to do itself.
//! The text names every node by a number, so any name is safe.

use std::collections::BTreeSet;
use std::fmt::Write;

use rapidhash::RapidHashMap;

use super::table::thousands;
use crate::models::{Arc, DFG, Involvement, Kind, Leaf, Operator, ProcessTree};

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

impl ProcessTree {
    /// Returns the tree in the DOT language of [Graphviz](https://graphviz.org).
    ///
    /// Operators are circles with their symbol, activities are boxes and
    /// `τ` is a dashed box. The children of a node are in their order, and
    /// the edge to the redo part of a loop is dashed. An annotated leaf
    /// lists its object types in their colors, with how the activity
    /// involves them.
    ///
    /// ```
    /// use oceldb::models::ProcessTree as T;
    ///
    /// let tree = T::sequence([T::activity("place"), T::activity("pay")]);
    /// let dot = tree.to_dot();
    /// assert!(dot.contains("label=\"→\""));
    /// assert!(dot.contains("<b>place</b>"));
    /// ```
    pub fn to_dot(&self) -> String {
        let otypes: BTreeSet<&str> = self
            .leaves()
            .flat_map(|leaf| leaf.types().map(|(otype, _)| otype))
            .collect();
        let otypes: Vec<&str> = otypes.into_iter().collect();

        let mut dot = String::from("digraph ProcessTree {\n");
        let _ = writeln!(dot, "  ordering=out;");
        let _ = writeln!(dot, "  node [{FONT} fontsize=11];");
        // The subtrees still to draw, the next one last, with the node and
        // whether they are the redo part of a loop.
        let mut todo: Vec<(&ProcessTree, Option<usize>, bool)> = vec![(self, None, false)];
        let mut next = 0;
        while let Some((tree, parent, redo)) = todo.pop() {
            let id = next;
            next += 1;
            let node = match (tree.kind(), tree.operator_and_children()) {
                (Kind::Leaf(leaf), _) if leaf.is_silent() => {
                    format!(
                        "label=<{}> shape=box style=\"rounded,dashed\"",
                        leaf_label(leaf, &otypes)
                    )
                }
                (Kind::Leaf(leaf), _) => {
                    format!(
                        "label=<{}> shape=box style=rounded",
                        leaf_label(leaf, &otypes)
                    )
                }
                (_, Some((operator, children))) => {
                    let is_loop = operator == Operator::Loop;
                    for (i, child) in children.iter().enumerate().rev() {
                        todo.push((child, Some(id), is_loop && i == 1));
                    }
                    format!(
                        "label={} shape=circle fixedsize=true width=0.4",
                        quote(&operator.symbol().to_string())
                    )
                }
                _ => String::new(),
            };
            let _ = writeln!(dot, "  n{id} [{node}];");
            if let Some(parent) = parent {
                let style = if redo { " [style=dashed]" } else { "" };
                let _ = writeln!(dot, "  n{parent} -> n{id}{style};");
            }
        }
        dot.push_str("}\n");
        dot
    }
}

/// The name of an activity, bold, or `τ`, and its object types below it.
fn leaf_label(leaf: &Leaf, otypes: &[&str]) -> String {
    let mut label = match leaf.activity() {
        Some(activity) => format!("<b>{}</b>", html(activity)),
        None => "τ".to_owned(),
    };
    for (otype, of) in leaf.types() {
        let c = color(otypes.binary_search(&otype).unwrap_or(0));
        let _ = write!(label, "<br/><font color=\"{c}\">{}</font>", html(otype));
        if leaf.is_silent() {
            continue;
        }
        let how = involved(of, leaf.arc(otype).unwrap_or_default());
        if !how.is_empty() {
            let _ = write!(label, " <font point-size=\"9\">{}</font>", how.join(", "));
        }
    }
    label
}

/// The words for how an activity involves a type, if it is not one object
/// in each event.
fn involved(of: Involvement, arc: Arc) -> Vec<&'static str> {
    [
        (arc.is_variable(), "variable"),
        (arc.is_optional(), "optional"),
        (of.is_divergent(), "divergent"),
    ]
    .into_iter()
    .filter_map(|(is, word)| is.then_some(word))
    .collect()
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

/// Text inside a DOT label in HTML.
fn html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
