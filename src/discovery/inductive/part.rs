//! [`Part`], a part of the graph the miner works on, and how a cut splits
//! it into smaller parts.

use rapidhash::RapidHashMap;

use crate::models::DFG;

/// What the objects of one type do in a part: their edges, starts, ends
/// and skips.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Flow {
    /// The edges between nodes and their counts, sorted.
    arcs: Vec<(usize, usize, u64)>,
    /// How often objects start at each node.
    starts: Vec<u64>,
    /// How often objects end at each node.
    ends: Vec<u64>,
    /// How often objects go past the part without an event in it.
    skips: u64,
    /// Whether the objects take part in the activity of each node, even
    /// if only by edges that divergence explains.
    here: Vec<bool>,
}

impl Flow {
    /// Whether the objects take part in the activity of `node`.
    pub(super) fn is_here(&self, node: usize) -> bool {
        self.here[node]
    }

    /// Whether the objects go from `a` to `b`.
    pub(super) fn has_arc(&self, a: usize, b: usize) -> bool {
        self.arcs
            .binary_search_by_key(&(a, b), |&(x, y, _)| (x, y))
            .is_ok()
    }

    /// Whether the objects start at `node`.
    pub(super) fn starts_at(&self, node: usize) -> bool {
        self.starts[node] > 0
    }

    /// Whether the objects end at `node`.
    pub(super) fn ends_at(&self, node: usize) -> bool {
        self.ends[node] > 0
    }

    /// Whether the objects take part in an activity of the part.
    fn takes_part(&self) -> bool {
        self.here.contains(&true)
    }

    fn empty(nodes: usize) -> Self {
        Self {
            arcs: Vec::new(),
            starts: vec![0; nodes],
            ends: vec![0; nodes],
            skips: 0,
            here: vec![false; nodes],
        }
    }

    /// The flows added up.
    fn sum<'f>(nodes: usize, flows: impl IntoIterator<Item = &'f Flow>) -> Self {
        let mut all = Self::empty(nodes);
        let mut arcs: RapidHashMap<(usize, usize), u64> = RapidHashMap::default();
        for flow in flows {
            for (sum, n) in all.starts.iter_mut().zip(&flow.starts) {
                *sum += n;
            }
            for (sum, n) in all.ends.iter_mut().zip(&flow.ends) {
                *sum += n;
            }
            for &(a, b, n) in &flow.arcs {
                *arcs.entry((a, b)).or_default() += n;
            }
            for (any, &here) in all.here.iter_mut().zip(&flow.here) {
                *any |= here;
            }
            all.skips += flow.skips;
        }
        all.arcs = arcs.into_iter().map(|((a, b), n)| (a, b, n)).collect();
        all.arcs.sort_unstable();
        all
    }
}

/// A part of the graph that the miner works on.
///
/// The part keeps the flow of each object type and their sum. The cuts
/// look at the sum; the flows of the types go along with every split, so
/// that each type can be looked at on its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Part<'a> {
    /// The activities, the nodes of the part.
    names: Vec<&'a str>,
    /// The object types and their flows, sorted by type.
    types: Vec<(&'a str, Flow)>,
    /// The flows of all types added up.
    all: Flow,
}

impl<'a> Part<'a> {
    /// The whole graph without the edges that divergence explains and
    /// without the types that are resources, as one part.
    pub(super) fn of(dfg: &'a DFG, resource: impl Fn(&str) -> bool) -> Self {
        let free = dfg.without_divergence();
        // Both ends of an edge have a pair, so the pairs give all nodes.
        let mut names: Vec<&str> = Vec::new();
        let mut position: RapidHashMap<&str, usize> = RapidHashMap::default();
        for pair in dfg.pairs() {
            position.entry(pair.activity()).or_insert_with(|| {
                names.push(pair.activity());
                names.len() - 1
            });
        }
        let nodes = names.len();
        let otypes = dfg.pairs().map(|pair| pair.otype());
        let mut otypes: Vec<&'a str> = otypes.filter(|&t| !resource(t)).collect();
        otypes.sort_unstable();
        otypes.dedup();
        let mut types: Vec<(&'a str, Flow)> =
            otypes.iter().map(|&t| (t, Flow::empty(nodes))).collect();
        let index = |otype: &str| otypes.binary_search(&otype).ok();
        // The pairs are the same in both graphs, and only `dfg` lives
        // long enough to lend its names.
        for pair in dfg.pairs() {
            let (Some(t), Some(&i)) = (index(pair.otype()), position.get(pair.activity())) else {
                continue;
            };
            types[t].1.here[i] = true;
            types[t].1.starts[i] += pair.starts();
            types[t].1.ends[i] += pair.ends();
        }
        for edge in free.edges() {
            let (Some(t), Some(&a), Some(&b)) = (
                index(edge.otype()),
                position.get(edge.source()),
                position.get(edge.target()),
            ) else {
                continue;
            };
            types[t].1.arcs.push((a, b, edge.count()));
        }
        for (_, flow) in &mut types {
            flow.arcs.sort_unstable();
        }
        Self::new(names, types)
    }

    /// The part of the flows. A type that takes part in none of the nodes
    /// does not belong to the part: going past it is no skip.
    fn new(names: Vec<&'a str>, mut types: Vec<(&'a str, Flow)>) -> Self {
        types.retain(|(_, f)| f.takes_part());
        let all = Flow::sum(names.len(), types.iter().map(|(_, f)| f));
        Self { names, types, all }
    }

    /// The activities, the nodes of the part.
    pub(super) fn names(&self) -> &[&'a str] {
        &self.names
    }

    /// The edges of all types between nodes and their counts, sorted.
    pub(super) fn arcs(&self) -> &[(usize, usize, u64)] {
        &self.all.arcs
    }

    /// How often objects of all types start at each node.
    pub(super) fn starts(&self) -> &[u64] {
        &self.all.starts
    }

    /// How often objects of all types end at each node.
    pub(super) fn ends(&self) -> &[u64] {
        &self.all.ends
    }

    /// The object types that take part in the part, sorted.
    pub(super) fn otypes(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.types.iter().map(|&(t, _)| t)
    }

    /// The object types whose objects skip the part, sorted.
    pub(super) fn skipping(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.types
            .iter()
            .filter(|(_, f)| f.skips > 0)
            .map(|&(t, _)| t)
    }

    /// The flows of the types that take part in the part.
    pub(super) fn flows(&self) -> impl Iterator<Item = &Flow> + Clone {
        self.types.iter().map(|(_, f)| f)
    }

    /// How often objects of all types go past the part without an event
    /// in it. The part may be skipped if this is not zero.
    pub(super) fn skips(&self) -> u64 {
        self.all.skips
    }

    /// The part with each flow changed by `change`.
    fn map(&self, change: impl Fn(&Flow) -> Flow) -> Self {
        let types = self.types.iter().map(|(t, f)| (*t, change(f))).collect();
        Self::new(self.names.clone(), types)
    }

    /// The part that no object skips.
    pub(super) fn without_skips(self) -> Self {
        self.map(|f| Flow {
            skips: 0,
            ..f.clone()
        })
    }

    /// Whether an edge leads from an end back to a start of the part.
    fn back(&self, a: usize, b: usize) -> bool {
        self.all.ends[a] > 0 && self.all.starts[b] > 0
    }

    /// The part without its edges from an end back to a start, for the tau
    /// loop; `None` if it has no such edge.
    pub(super) fn without_back_edges(&self) -> Option<Self> {
        if !self.all.arcs.iter().any(|&(a, b, _)| self.back(a, b)) {
            return None;
        }
        Some(self.map(|f| {
            Flow {
                arcs: f
                    .arcs
                    .iter()
                    .copied()
                    .filter(|&(a, b, _)| !self.back(a, b))
                    .collect(),
                ..f.clone()
            }
        }))
    }

    /// Every activity on its own, each a start and an end of the types
    /// that take part in it, for the flower model.
    pub(super) fn flower(&self) -> Self {
        let nodes = self.names.len();
        let mut covered = vec![false; nodes];
        let mut types: Vec<(&'a str, Flow)> = Vec::with_capacity(self.types.len());
        for (otype, f) in &self.types {
            let ones: Vec<u64> = f.here.iter().map(|&h| u64::from(h)).collect();
            for (c, h) in covered.iter_mut().zip(&f.here) {
                *c |= h;
            }
            let flow = Flow {
                arcs: Vec::new(),
                starts: ones.clone(),
                ends: ones,
                skips: 0,
                here: f.here.clone(),
            };
            types.push((otype, flow));
        }
        // Every node needs a start and an end; one no type takes part in
        // goes to the first type.
        if let Some((_, first)) = types.first_mut() {
            for node in (0..nodes).filter(|&n| !covered[n]) {
                first.starts[node] = 1;
                first.ends[node] = 1;
                first.here[node] = true;
            }
        }
        Self::new(self.names.clone(), types)
    }
}

/// How the starts, ends and skips of the parts follow from a cut.
#[derive(Clone, Copy)]
pub(super) enum Split {
    /// The parts do not follow each other: `×` and `∧`.
    Apart,
    /// The parts follow each other in their order.
    Sequence,
    /// The first part is the body of a loop, the second its redo part.
    Loop,
}

impl<'a> Part<'a> {
    pub(super) fn has_arc(&self, a: usize, b: usize) -> bool {
        self.all
            .arcs
            .binary_search_by_key(&(a, b), |&(x, y, _)| (x, y))
            .is_ok()
    }

    /// The parts of the groups, `group[node]` for each node, in the order
    /// of the group numbers.
    pub(super) fn split(&self, group: &[usize], how: Split) -> Vec<Part<'a>> {
        let count = group.iter().max().map_or(0, |g| g + 1);
        let mut names: Vec<Vec<&'a str>> = vec![Vec::new(); count];
        // The position of each node in its part.
        let mut local = vec![0; group.len()];
        for (node, &g) in group.iter().enumerate() {
            local[node] = names[g].len();
            names[g].push(self.names[node]);
        }
        let mut flows: Vec<Vec<(&'a str, Flow)>> = vec![Vec::new(); count];
        for (otype, flow) in &self.types {
            let split = self.split_flow(flow, group, &local, &names, how);
            for (g, flow) in split.into_iter().enumerate() {
                flows[g].push((otype, flow));
            }
        }
        names
            .into_iter()
            .zip(flows)
            .map(|(names, types)| Self::new(names, types))
            .collect()
    }

    /// One flow split into the flows of the parts.
    fn split_flow(
        &self,
        flow: &Flow,
        group: &[usize],
        local: &[usize],
        names: &[Vec<&str>],
        how: Split,
    ) -> Vec<Flow> {
        let mut parts: Vec<Flow> = names.iter().map(|n| Flow::empty(n.len())).collect();
        for (node, &g) in group.iter().enumerate() {
            parts[g].starts[local[node]] = flow.starts[node];
            parts[g].ends[local[node]] = flow.ends[node];
            parts[g].here[local[node]] = flow.here[node];
        }
        for &(a, b, n) in &flow.arcs {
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
                    part.skips += n;
                }
            }
        }
        match how {
            Split::Apart => {}
            Split::Sequence => {
                // Objects that start late skip the parts before, those that
                // end early the parts after.
                for (node, &g) in group.iter().enumerate() {
                    let (starts, ends) = (flow.starts[node], flow.ends[node]);
                    parts.iter_mut().take(g).for_each(|p| p.skips += starts);
                    parts.iter_mut().skip(g + 1).for_each(|p| p.skips += ends);
                }
            }
            Split::Loop => {
                // Objects that start the body again right after its end
                // skip the redo part. Inside the body, such an edge is the
                // loop itself.
                let again: u64 = flow
                    .arcs
                    .iter()
                    .filter(|&&(a, b, _)| self.back(a, b))
                    .map(|&(_, _, n)| n)
                    .sum();
                if let Some(redo) = parts.get_mut(1) {
                    redo.skips = again;
                }
                let body: Vec<usize> = (0..group.len()).filter(|&n| group[n] == 0).collect();
                if let Some(first) = parts.first_mut() {
                    first.arcs.retain(|&(a, b, _)| !self.back(body[a], body[b]));
                }
            }
        }
        for part in &mut parts {
            part.arcs.sort_unstable();
        }
        parts
    }

    /// Whether the objects of each type do the only activity of the part
    /// about once, for the single activity base case of IMf.
    ///
    /// Of the objects of a type that pass the part, each either skips it, does the
    /// activity once, or repeats it. Leemans estimates p̂ as the passes
    /// divided by the passes and activities together. It is ½ if all do
    /// the activity exactly once, and the activity is about once if p̂ is
    /// within `ratio` of ½.
    pub(super) fn about_once(&self, ratio: f64) -> bool {
        let once = |f: &Flow| {
            let entries: u64 = f.starts.iter().sum();
            let again: u64 = f.arcs.iter().map(|&(_, _, n)| n).sum();
            let passes = (entries + f.skips) as f64;
            let activities = (entries + again) as f64;
            (passes / (passes + activities) - 0.5).abs() < ratio
        };
        !self.types.is_empty() && self.types.iter().all(|(_, f)| once(f))
    }

    /// The part without rare behaviour, for the filter of IMf, for each
    /// type on its own.
    ///
    /// Keeps a start of a type if it is at least `ratio` times the most
    /// frequent start of the type. From each node, keeps an edge and the
    /// end of a type if they are at least `ratio` times the most frequent
    /// of the edges and the end of the type at that node. The most frequent
    /// ones always stay.
    pub(super) fn without_rare(&self, ratio: f64) -> Self {
        let frequent = |n: u64, most: u64| n as f64 >= ratio * most as f64;
        self.map(|f| {
            // The end counts as one of the ways to leave a node.
            let mut highest = f.ends.clone();
            for &(a, _, n) in &f.arcs {
                highest[a] = n.max(highest[a]);
            }
            let most_starts = f.starts.iter().copied().max().unwrap_or(0);
            Flow {
                arcs: (f.arcs.iter().copied())
                    .filter(|&(a, _, n)| frequent(n, highest[a]))
                    .collect(),
                starts: (f.starts.iter())
                    .map(|&n| if frequent(n, most_starts) { n } else { 0 })
                    .collect(),
                ends: (f.ends.iter().zip(&highest))
                    .map(|(&n, &most)| if frequent(n, most) { n } else { 0 })
                    .collect(),
                skips: f.skips,
                here: f.here.clone(),
            }
        })
    }
}
