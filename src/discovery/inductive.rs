//! [`InductiveMiner`], the Inductive Miner on the directly-follows graph
//! of a log (IMd).
//!
//! The miner follows Leemans, *Robust Process Mining with Guarantees*
//! (PhD thesis, Eindhoven, 2017): it looks for a cut that splits the
//! activities into groups, splits the graph by it, and goes on with each
//! part. A part remembers whether objects may skip it, which a graph alone
//! cannot show after the split.
//!
//! The object-centric part follows van Detten et al.
//! ([ICPM 2024](https://doi.org/10.1109/ICPM63005.2024.10680659)): the
//! edges of all object types without divergence form one graph.

use rapidhash::RapidHashMap;

use super::DirectlyFollowsMiner;
use super::graph::{groups, reachable};
use crate::OCEL;
use crate::models::{DFG, Operator, ProcessTree};

/// Discovers a process tree from a log.
///
/// Mines the [directly-follows graph](super::DirectlyFollowsMiner) of the
/// log without the edges that divergence explains, as
/// [`DFG::without_divergence`] gives it. The edges of all object types form
/// one graph, with the starts and ends of all types. The leaves of the tree
/// have the [involvements](crate::models::Involvements) of the log.
///
/// Where no cut fits, a graph with edges from its ends back to its starts
/// becomes a loop of what remains, `↺(…, τ)`. Otherwise every activity may
/// happen in any order, `↺(τ, ×(a, b, …))`.
///
/// Every activity that some object takes part in is in exactly one leaf.
/// To leave out rare behaviour, set a
/// [noise threshold](Self::noise_threshold).
///
/// # Performance
///
/// Discovering the graph reads every link twice, see
/// [`DirectlyFollowsMiner`](super::DirectlyFollowsMiner). Mining the tree
/// is independent of the size of the log. The cuts compare all pairs of
/// activities and the tree is about as deep as there are activities, so the
/// time grows up to the cube of their number: well below a millisecond for
/// tens of activities, noticeable for thousands.
///
/// # Examples
///
/// ```
/// use oceldb::discovery::InductiveMiner;
/// use oceldb::{OCEL, Timestamp};
///
/// let t = Timestamp::from_unix_micros;
/// let ocel = OCEL::builder()
///     .object("o1", "order")
///     .object("o2", "order")
///     .event("e1", "place", t(0))
///     .event("e2", "pay", t(1))
///     .event("e3", "ship", t(2))
///     .event("e4", "place", t(3))
///     .event("e5", "ship", t(4))
///     .link("e1", "o1", None)
///     .link("e2", "o1", None)
///     .link("e3", "o1", None)
///     .link("e4", "o2", None)
///     .link("e5", "o2", None)
///     .build()?;
///
/// let tree = InductiveMiner::new().mine(&ocel);
/// assert_eq!(tree.notation(), "→(place, ×(pay, τ), ship)");
/// # Ok::<(), oceldb::BuildError>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct InductiveMiner {
    noise: f64,
}

impl InductiveMiner {
    /// Returns a miner with the default options: it keeps all behaviour.
    ///
    /// Equivalent to [`Self::default`].
    pub const fn new() -> Self {
        Self { noise: 0.0 }
    }

    /// Sets how rare an edge may be before the miner leaves it out.
    ///
    /// The miner keeps an edge of the graph if it was taken at least
    /// `ratio` times as often as the most frequent edge with the same
    /// source and object type, as [`DFG::without_rare_edges`] does. Edges
    /// that divergence explains are left out before, so they do not count. The
    /// default 0 keeps all edges, 1 only the most frequent ones. Values
    /// between 0.1 and 0.3 often leave out exceptions without losing the
    /// main flow.
    ///
    /// No activity gets lost: the strongest path from the start to each
    /// activity and on to the end stays for each object type.
    ///
    /// # Examples
    ///
    /// ```
    /// use oceldb::discovery::InductiveMiner;
    /// use oceldb::{OCEL, Timestamp};
    ///
    /// // Nine orders are paid before they are shipped, one the other way.
    /// let mut builder = OCEL::builder();
    /// for i in 0..10 {
    ///     let order = format!("o{i}");
    ///     let steps = match i {
    ///         0 => ["place", "ship", "pay", "archive"],
    ///         _ => ["place", "pay", "ship", "archive"],
    ///     };
    ///     builder = builder.object(&order, "order");
    ///     for (j, activity) in steps.into_iter().enumerate() {
    ///         let event = format!("e{i}{j}");
    ///         let time = Timestamp::from_unix_micros(4 * i + j as i64);
    ///         builder = builder.event(&event, activity, time).link(&event, &order, None);
    ///     }
    /// }
    /// let ocel = builder.build()?;
    ///
    /// let all = InductiveMiner::new().mine(&ocel);
    /// assert_eq!(all.notation(), "→(place, ∧(pay, ship), archive)");
    /// let tree = InductiveMiner::new().noise_threshold(0.2).mine(&ocel);
    /// assert_eq!(tree.notation(), "→(place, pay, ship, archive)");
    /// # Ok::<(), oceldb::BuildError>(())
    /// ```
    pub fn noise_threshold(mut self, ratio: f64) -> Self {
        self.noise = ratio;
        self
    }

    /// Returns the noise threshold, 0 unless [set](Self::noise_threshold).
    pub fn noise(&self) -> f64 {
        self.noise
    }

    /// Returns the process tree of `ocel`.
    pub fn mine(&self, ocel: &OCEL) -> ProcessTree {
        // Divergent edges go first, so that they don't count as frequent
        // edges when the rare ones are left out.
        let dfg = DirectlyFollowsMiner::new().mine(ocel).without_divergence();
        if self.noise > 0.0 {
            inductive(&dfg.without_rare_edges(self.noise))
        } else {
            inductive(&dfg)
        }
    }
}

fn inductive(dfg: &DFG) -> ProcessTree {
    let free = dfg.without_divergence();
    // Both ends of an edge have a pair, so the pairs give all nodes.
    let mut names: Vec<&str> = Vec::new();
    let mut position: RapidHashMap<&str, usize> = RapidHashMap::default();
    let (mut starts, mut ends) = (Vec::new(), Vec::new());
    for pair in free.pairs() {
        let i = *position.entry(pair.activity()).or_insert_with(|| {
            names.push(pair.activity());
            starts.push(0);
            ends.push(0);
            names.len() - 1
        });
        starts[i] += pair.starts();
        ends[i] += pair.ends();
    }
    let mut arcs: RapidHashMap<(usize, usize), u64> = RapidHashMap::default();
    for edge in free.edges() {
        let (Some(&a), Some(&b)) = (position.get(edge.source()), position.get(edge.target()))
        else {
            continue;
        };
        *arcs.entry((a, b)).or_default() += edge.count();
    }
    let mut arcs: Vec<_> = arcs.into_iter().map(|((a, b), n)| (a, b, n)).collect();
    arcs.sort_unstable();
    let part = Part {
        names,
        arcs,
        starts,
        ends,
        skip: false,
    };
    mine(part).annotate(dfg.involvements())
}

/// A part of the graph that the miner works on.
#[derive(Clone)]
struct Part<'a> {
    /// The activities, the nodes of the part.
    names: Vec<&'a str>,
    /// The edges between nodes and their counts.
    arcs: Vec<(usize, usize, u64)>,
    /// How often objects start at each node.
    starts: Vec<u64>,
    /// How often objects end at each node.
    ends: Vec<u64>,
    /// Whether objects may skip the part.
    skip: bool,
}

fn mine(part: Part<'_>) -> ProcessTree {
    if part.skip {
        let rest = Part {
            skip: false,
            ..part
        };
        if rest.names.is_empty() {
            return ProcessTree::tau();
        }
        return ProcessTree::choice([ProcessTree::tau(), mine(rest)]);
    }
    match part.names.as_slice() {
        [] => return ProcessTree::tau(),
        // A single node can only have an edge to itself.
        [name] if part.arcs.is_empty() => return ProcessTree::activity(name),
        [name] => return ProcessTree::looping(ProcessTree::activity(name), ProcessTree::tau()),
        _ => {}
    }
    let cut = choice(&part)
        .map(|groups| (Operator::Choice, part.split(&groups, Split::Apart)))
        .or_else(|| {
            sequence(&part).map(|groups| (Operator::Sequence, part.split(&groups, Split::Sequence)))
        })
        .or_else(|| {
            concurrency(&part)
                .map(|groups| (Operator::Concurrency, part.split(&groups, Split::Apart)))
        })
        .or_else(|| {
            looping(&part).map(|groups| (Operator::Loop, part.split(&groups, Split::Loop)))
        });
    if let Some((operator, parts)) = cut {
        let children = parts.into_iter().map(mine).collect();
        if let Ok(tree) = ProcessTree::operator(operator, children) {
            return tree;
        }
    }
    tau_loop(&part).unwrap_or_else(|| flower(part))
}

/// `↺(body, τ)`: the part without the edges from its ends back to its
/// starts, repeated. This is the tau loop of the Inductive Miner, on a
/// graph.
fn tau_loop(part: &Part<'_>) -> Option<ProcessTree> {
    let back = |&(a, b, _): &(usize, usize, u64)| part.ends[a] > 0 && part.starts[b] > 0;
    if !part.arcs.iter().any(back) {
        return None;
    }
    let mut body = part.clone();
    body.arcs.retain(|arc| !back(arc));
    Some(ProcessTree::looping(mine(body), ProcessTree::tau()))
}

/// `↺(τ, ×(a, b, …))`: every activity, in any order and number.
fn flower(part: Part<'_>) -> ProcessTree {
    let nodes = part.names.len();
    let redo = Part {
        names: part.names,
        arcs: Vec::new(),
        starts: vec![1; nodes],
        ends: vec![1; nodes],
        skip: false,
    };
    ProcessTree::looping(ProcessTree::tau(), mine(redo))
}

/// How the starts, ends and skips of the parts follow from a cut.
#[derive(Clone, Copy)]
enum Split {
    /// The parts do not follow each other: `×` and `∧`.
    Apart,
    /// The parts follow each other in their order.
    Sequence,
    /// The first part is the body of a loop, the second its redo part.
    Loop,
}

impl<'a> Part<'a> {
    fn has_arc(&self, a: usize, b: usize) -> bool {
        self.arcs
            .binary_search_by_key(&(a, b), |&(x, y, _)| (x, y))
            .is_ok()
    }

    /// The parts of the groups, `group[node]` for each node, in the order
    /// of the group numbers.
    fn split(&self, group: &[usize], how: Split) -> Vec<Part<'a>> {
        let count = group.iter().max().map_or(0, |g| g + 1);
        let mut parts: Vec<Part<'a>> = (0..count)
            .map(|_| Part {
                names: Vec::new(),
                arcs: Vec::new(),
                starts: Vec::new(),
                ends: Vec::new(),
                skip: false,
            })
            .collect();
        // The position of each node in its part.
        let mut local = vec![0; group.len()];
        for (node, &g) in group.iter().enumerate() {
            let part = &mut parts[g];
            local[node] = part.names.len();
            part.names.push(self.names[node]);
            part.starts.push(self.starts[node]);
            part.ends.push(self.ends[node]);
        }
        for &(a, b, n) in &self.arcs {
            let (ga, gb) = (group[a], group[b]);
            if ga == gb {
                parts[ga].arcs.push((local[a], local[b], n));
                continue;
            }
            match how {
                Split::Apart => {}
                // Leaving a part ends it, entering one starts it.
                Split::Sequence | Split::Loop => {
                    parts[ga].ends[local[a]] += n;
                    parts[gb].starts[local[b]] += n;
                }
            }
            if let Split::Sequence = how {
                // Edges only lead forward, so an edge jumps over the parts
                // between its ends.
                for part in parts.iter_mut().take(gb).skip(ga + 1) {
                    part.skip = true;
                }
            }
        }
        match how {
            Split::Apart => {}
            Split::Sequence => {
                // Objects that start late skip the parts before, those that
                // end early the parts after.
                for node in 0..group.len() {
                    if self.starts[node] > 0 {
                        parts[..group[node]].iter_mut().for_each(|p| p.skip = true);
                    }
                    if self.ends[node] > 0 {
                        parts[group[node] + 1..]
                            .iter_mut()
                            .for_each(|p| p.skip = true);
                    }
                }
            }
            Split::Loop => {
                // Objects that start the body again right after its end
                // skip the redo part. Inside the body, such an edge is the
                // loop itself.
                let back = |a: usize, b: usize| self.ends[a] > 0 && self.starts[b] > 0;
                let again = self.arcs.iter().any(|&(a, b, _)| back(a, b));
                if let Some(redo) = parts.get_mut(1) {
                    redo.skip = again;
                }
                let body: Vec<usize> = (0..group.len()).filter(|&n| group[n] == 0).collect();
                if let Some(first) = parts.first_mut() {
                    first.arcs.retain(|&(a, b, _)| !back(body[a], body[b]));
                }
            }
        }
        for part in &mut parts {
            part.arcs.sort_unstable();
        }
        parts
    }
}

/// `×`: the groups that no edge connects.
fn choice(part: &Part<'_>) -> Option<Vec<usize>> {
    let group = groups(part.names.len(), |a, b| {
        part.has_arc(a, b) || part.has_arc(b, a)
    });
    at_least_two(group)
}

/// `→`: groups that each come after the groups before. Two nodes are in one
/// group if each can reach the other, or neither can.
fn sequence(part: &Part<'_>) -> Option<Vec<usize>> {
    let nodes = part.names.len();
    let pairs: Vec<_> = part.arcs.iter().map(|&(a, b, _)| (a, b)).collect();
    let reach = reachable(nodes, &pairs);
    let group = groups(nodes, |a, b| reach[a][b] == reach[b][a]);
    let count = group.iter().max().map_or(0, |g| g + 1);
    if count < 2 {
        return None;
    }
    // Order the groups: earlier nodes have fewer predecessors and more
    // successors. All nodes of a group agree on this.
    let mut first = vec![usize::MAX; count];
    for (node, &g) in group.iter().enumerate() {
        first[g] = first[g].min(node);
    }
    let rank = |node: usize| {
        let before = (0..nodes).filter(|&x| reach[x][node]).count();
        let after = reach[node].iter().filter(|&&r| r).count();
        before + (nodes - after)
    };
    let mut order: Vec<usize> = (0..count).collect();
    order.sort_by_key(|&g| (rank(first[g]), first[g]));
    let mut position = vec![0; count];
    for (i, &g) in order.iter().enumerate() {
        position[g] = i;
    }
    let group: Vec<usize> = group.iter().map(|&g| position[g]).collect();
    at_least_two(strict(part, group, count))
}

/// The strict sequence cut: merges groups that objects skip together, so
/// that a skip becomes one `×(τ, …)` around them (Leemans, page 233).
fn strict(part: &Part<'_>, mut group: Vec<usize>, count: usize) -> Vec<usize> {
    // The earliest group with an edge into each group, and the latest group
    // an edge from each group leads to. Starts and ends count as edges from
    // before and to after all groups.
    let mut from = vec![usize::MAX; count];
    let mut to = vec![0_usize; count];
    let mut starts_here = vec![false; count];
    let mut ends_here = vec![false; count];
    for (node, &g) in group.iter().enumerate() {
        starts_here[g] |= part.starts[node] > 0;
        ends_here[g] |= part.ends[node] > 0;
    }
    for &(a, b, _) in &part.arcs {
        from[group[b]] = from[group[b]].min(group[a]);
        to[group[a]] = to[group[a]].max(group[b]);
    }
    let reaches_back = |g: usize, p: usize| starts_here[g] || from[g] < p;
    let reaches_on = |g: usize, p: usize| ends_here[g] || to[g] > p;
    let skippable = |p: usize| {
        let jump = part
            .arcs
            .iter()
            .any(|&(a, b, _)| group[a] < p && group[b] > p);
        let late = (0..group.len()).any(|n| part.starts[n] > 0 && group[n] > p);
        let early = (0..group.len()).any(|n| part.ends[n] > 0 && group[n] < p);
        jump || late || early
    };
    let mut into: Vec<usize> = (0..count).collect();
    for p in 0..count {
        if !skippable(p) {
            continue;
        }
        // Merging a group also merges what it was merged with before.
        let mut merge = |q: usize| {
            let (old, new) = (into[q], into[p]);
            into.iter_mut()
                .filter(|g| **g == old)
                .for_each(|g| *g = new);
        };
        let mut q = p;
        while q > 0 && !reaches_on(q - 1, p) {
            q -= 1;
            merge(q);
        }
        let mut q = p + 1;
        while q < count && !reaches_back(q, p) {
            merge(q);
            q += 1;
        }
    }
    // Number the merged groups again, in order.
    let mut number = vec![usize::MAX; count];
    let mut next = 0;
    for &target in &into {
        if number[target] == usize::MAX {
            number[target] = next;
            next += 1;
        }
    }
    for g in &mut group {
        *g = number[into[*g]];
    }
    group
}

/// `∧`: groups whose nodes all follow each other both ways, each with a
/// start and an end.
fn concurrency(part: &Part<'_>) -> Option<Vec<usize>> {
    let nodes = part.names.len();
    let group = groups(nodes, |a, b| !(part.has_arc(a, b) && part.has_arc(b, a)));
    let count = group.iter().max().map_or(0, |g| g + 1);
    let mut starts = vec![false; count];
    let mut ends = vec![false; count];
    for node in 0..nodes {
        starts[group[node]] |= part.starts[node] > 0;
        ends[group[node]] |= part.ends[node] > 0;
    }
    // A group without a start or an end joins the first one with both.
    let whole = (0..count).find(|&g| starts[g] && ends[g])?;
    let group = group
        .into_iter()
        .map(|g| if starts[g] && ends[g] { g } else { whole })
        .collect();
    at_least_two(renumber(group))
}

/// `↺`: the starts and ends with what belongs to them as the body, the rest
/// as the redo part.
fn looping(part: &Part<'_>) -> Option<Vec<usize>> {
    let nodes = part.names.len();
    let edge = |a: usize| part.starts[a] > 0 || part.ends[a] > 0;
    // The parts between the ends and the starts.
    let inner = groups(nodes, |a, b| {
        !edge(a) && !edge(b) && (part.has_arc(a, b) || part.has_arc(b, a))
    });
    let mut body: Vec<bool> = vec![false; inner.iter().max().map_or(0, |g| g + 1)];
    for node in 0..nodes {
        if edge(node) {
            body[inner[node]] = true;
        }
    }
    let is_start = |a: usize| part.starts[a] > 0;
    let is_end = |a: usize| part.ends[a] > 0;
    let starts: Vec<usize> = (0..nodes).filter(|&a| is_start(a)).collect();
    let ends: Vec<usize> = (0..nodes).filter(|&a| is_end(a)).collect();
    for &(a, b, _) in &part.arcs {
        // The body goes on from a start that is no end, and into an end
        // that is no start.
        if is_start(a) && !is_end(a) {
            body[inner[b]] = true;
        }
        if is_end(b) && !is_start(b) {
            body[inner[a]] = true;
        }
        // The redo part leads back to all starts, from all ends.
        if !edge(a) && is_start(b) && !starts.iter().all(|&s| part.has_arc(a, s)) {
            body[inner[a]] = true;
        }
        if !edge(b) && is_end(a) && !ends.iter().all(|&e| part.has_arc(e, b)) {
            body[inner[b]] = true;
        }
    }
    let group: Vec<usize> = (0..nodes).map(|n| usize::from(!body[inner[n]])).collect();
    group.contains(&1).then_some(group)
}

/// The groups numbered again in the order of their first node.
fn renumber(group: Vec<usize>) -> Vec<usize> {
    let mut number: RapidHashMap<usize, usize> = RapidHashMap::default();
    group
        .into_iter()
        .map(|g| {
            let next = number.len();
            *number.entry(g).or_insert(next)
        })
        .collect()
}

fn at_least_two(group: Vec<usize>) -> Option<Vec<usize>> {
    group.iter().any(|&g| g > 0).then_some(group)
}
