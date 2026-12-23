//! The filters, which return a graph with fewer edges.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use super::{DFG, EdgeRow};

impl DFG {
    /// Returns the graph without the edges that divergence can explain.
    ///
    /// Drops an edge if its object type is [divergent](super::Pair::is_divergent)
    /// for both of its activities. A forklift that weighs one container after
    /// the other does not repeat a step of one case, although its edge from
    /// `weigh` to `weigh` looks like a loop. The pairs stay as they are.
    ///
    /// Without its object types, this is the divergence-free graph that van
    /// Detten et al. mine object-centric process trees from
    /// ([ICPM 2024](https://doi.org/10.1109/ICPM63005.2024.10680659)).
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::DirectlyFollowsMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // A forklift weighs two containers. Each container is then stocked.
    /// let mut builder = OCEL::builder().object("f1", "forklift");
    /// for (i, c) in ["c1", "c2"].into_iter().enumerate() {
    ///     let (weigh, stock) = (format!("w{i}"), format!("s{i}"));
    ///     builder = builder
    ///         .object(c, "container")
    ///         .event(&weigh, "weigh", Timestamp::from_unix_micros(2 * i as i64))
    ///         .event(&stock, "stock", Timestamp::from_unix_micros(2 * i as i64 + 1))
    ///         .link(&weigh, "f1", None)
    ///         .link(&weigh, c, None)
    ///         .link(&stock, c, None);
    /// }
    /// let dfg = DirectlyFollowsMiner::new().mine(&builder.build()?);
    /// let edges = |dfg: &oceldb::models::DFG| {
    ///     dfg.edges()
    ///         .map(|e| format!("{}: {} → {}", e.otype(), e.source(), e.target()))
    ///         .collect::<Vec<_>>()
    /// };
    ///
    /// assert_eq!(edges(&dfg), ["forklift: weigh → weigh", "container: weigh → stock"]);
    /// assert_eq!(edges(&dfg.without_divergence()), ["container: weigh → stock"]);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn without_divergence(&self) -> Self {
        let diverges = |otype, activity| {
            let key = (otype, activity);
            let found = self
                .pairs
                .binary_search_by_key(&key, |p| (p.otype, p.activity));
            found.is_ok_and(|i| self.pairs[i].counts.divergent)
        };
        let mut edges = self.edges.clone();
        edges.retain(|e| !(diverges(e.otype, e.source) && diverges(e.otype, e.target)));
        self.with_edges(edges)
    }

    /// Returns the graph without edges that are rare for their object type.
    ///
    /// Keeps an edge if its count is at least `ratio` times the highest count
    /// of an edge with the same source and object type. A `ratio` of 0 keeps
    /// all edges, 1 only the most frequent ones. Rare object types are thus
    /// not filtered more than frequent ones.
    ///
    /// No activity gets lost: for every object type, the strongest path from
    /// the start to each activity and from there to the end also stays. The
    /// strength of a path is its lowest count, including the
    /// [`starts`](super::Pair::starts) or [`ends`](super::Pair::ends) it
    /// begins or finishes with. The pairs stay as they are.
    ///
    /// A `ratio` above 1 keeps only these paths. A `ratio` that is not a
    /// number keeps no edge beyond them.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::DirectlyFollowsMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // Nine orders are paid after they are placed, one is cancelled.
    /// let mut builder = OCEL::builder();
    /// for i in 0..10 {
    ///     let (order, first, then) = (format!("o{i}"), format!("p{i}"), format!("n{i}"));
    ///     let next = if i == 0 { "cancel" } else { "pay" };
    ///     builder = builder
    ///         .object(&order, "order")
    ///         .event(&first, "place", Timestamp::from_unix_micros(2 * i))
    ///         .event(&then, next, Timestamp::from_unix_micros(2 * i + 1))
    ///         .link(&first, &order, None)
    ///         .link(&then, &order, None);
    /// }
    /// let dfg = DirectlyFollowsMiner::new().mine(&builder.build()?);
    /// assert_eq!(dfg.edges().len(), 2);
    ///
    /// // place → cancel is taken a ninth as often as place → pay, but it is
    /// // the only way to cancel, so it stays.
    /// let frequent = dfg.without_rare_edges(0.5);
    /// assert_eq!(frequent.edges().len(), 2);
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn without_rare_edges(&self, ratio: f64) -> Self {
        let mut edges = Vec::new();
        for of_type in self.edges.chunk_by(|a, b| a.otype == b.otype) {
            let keep = self.frequent(of_type, ratio);
            let kept = of_type.iter().zip(keep).filter(|(_, keep)| *keep);
            edges.extend(kept.map(|(edge, _)| edge.clone()));
        }
        self.with_edges(edges)
    }

    /// Whether to keep each of the edges, which are all those of one type.
    fn frequent(&self, edges: &[EdgeRow], ratio: f64) -> Vec<bool> {
        let otype = edges[0].otype;
        let start = self.pairs.partition_point(|r| r.otype < otype);
        let end = self.pairs.partition_point(|r| r.otype <= otype);
        let pairs = &self.pairs[start..end];
        // Both ends of an edge have a pair, at the position of the activity.
        let node = |a: u32| pairs.partition_point(|r| r.activity < a);
        let arcs: Vec<_> = edges
            .iter()
            .map(|e| (node(e.source), node(e.target), e.steps.count))
            .collect();

        let mut highest = vec![0; pairs.len()];
        for &(source, _, count) in &arcs {
            highest[source] = count.max(highest[source]);
        }
        let mut keep: Vec<_> = arcs
            .iter()
            .map(|&(source, _, count)| count as f64 >= ratio * highest[source] as f64)
            .collect();

        let starts: Vec<_> = pairs.iter().map(|p| p.counts.starts).collect();
        let ends: Vec<_> = pairs.iter().map(|p| p.counts.ends).collect();
        // A path to the end is one from the end with all arcs turned around.
        let turned: Vec<_> = arcs.iter().map(|&(from, to, n)| (to, from, n)).collect();
        for i in strongest(&starts, &arcs) {
            keep[i] = true;
        }
        for i in strongest(&ends, &turned) {
            keep[i] = true;
        }
        keep
    }
}

/// The positions of arcs that form a strongest path to every node that can
/// be reached.
///
/// An arc is a node it leaves, a node it enters and a weight, with nodes
/// given by their positions. A path enters the graph at a node with the
/// strength in `entries` and is as strong as its weakest part. Among equally
/// strong paths, heavier arcs are preferred. This is Dijkstra's algorithm
/// with the minimum in place of the sum.
fn strongest(entries: &[u64], arcs: &[(usize, usize, u64)]) -> Vec<usize> {
    let mut leaving = vec![Vec::new(); entries.len()];
    for (i, &(from, _, _)) in arcs.iter().enumerate() {
        leaving[from].push(i);
    }
    // The strength of a path, the weight of its last part, the node it leads
    // to, and its last arc unless it enters the graph there.
    let mut paths = BinaryHeap::new();
    for (node, &strength) in entries.iter().enumerate() {
        if strength > 0 {
            paths.push((strength, strength, Reverse(node), None));
        }
    }
    let mut reached = vec![false; entries.len()];
    let mut kept = Vec::new();
    while let Some((strength, _, Reverse(node), last)) = paths.pop() {
        if std::mem::replace(&mut reached[node], true) {
            continue;
        }
        kept.extend(last);
        for &i in &leaving[node] {
            let (_, to, weight) = arcs[i];
            paths.push((strength.min(weight), weight, Reverse(to), Some(i)));
        }
    }
    kept
}
