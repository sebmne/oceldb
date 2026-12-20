//! [`Part`], a part of the graph the miner works on, and how a cut splits
//! it into smaller parts.

use rapidhash::RapidHashMap;

use crate::models::DFG;

/// A part of the graph that the miner works on.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Part<'a> {
    /// The activities, the nodes of the part.
    pub(super) names: Vec<&'a str>,
    /// The edges between nodes and their counts.
    pub(super) arcs: Vec<(usize, usize, u64)>,
    /// How often objects start at each node.
    pub(super) starts: Vec<u64>,
    /// How often objects end at each node.
    pub(super) ends: Vec<u64>,
    /// How often objects go past the part without an event in it. The
    /// part may be skipped if this is not zero.
    pub(super) skips: u64,
}

impl<'a> Part<'a> {
    /// The whole graph without the edges that divergence explains, as one
    /// part. The edges, starts and ends of all object types add up.
    pub(super) fn of(dfg: &'a DFG) -> Self {
        let free = dfg.without_divergence();
        // Both ends of an edge have a pair, so the pairs give all nodes.
        let mut names: Vec<&str> = Vec::new();
        let mut position: RapidHashMap<&str, usize> = RapidHashMap::default();
        let (mut starts, mut ends) = (Vec::new(), Vec::new());
        // The pairs are the same in both graphs, and only `dfg` lives
        // long enough to lend its names.
        for pair in dfg.pairs() {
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
        Part {
            names,
            arcs,
            starts,
            ends,
            skips: 0,
        }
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
        self.arcs
            .binary_search_by_key(&(a, b), |&(x, y, _)| (x, y))
            .is_ok()
    }

    /// The parts of the groups, `group[node]` for each node, in the order
    /// of the group numbers.
    pub(super) fn split(&self, group: &[usize], how: Split) -> Vec<Part<'a>> {
        let count = group.iter().max().map_or(0, |g| g + 1);
        let mut parts: Vec<Part<'a>> = (0..count)
            .map(|_| Part {
                names: Vec::new(),
                arcs: Vec::new(),
                starts: Vec::new(),
                ends: Vec::new(),
                skips: 0,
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
                    let (starts, ends) = (self.starts[node], self.ends[node]);
                    parts.iter_mut().take(g).for_each(|p| p.skips += starts);
                    parts.iter_mut().skip(g + 1).for_each(|p| p.skips += ends);
                }
            }
            Split::Loop => {
                // Objects that start the body again right after its end
                // skip the redo part. Inside the body, such an edge is the
                // loop itself.
                let back = |a: usize, b: usize| self.ends[a] > 0 && self.starts[b] > 0;
                let again: u64 = self
                    .arcs
                    .iter()
                    .filter(|&&(a, b, _)| back(a, b))
                    .map(|&(_, _, n)| n)
                    .sum();
                if let Some(redo) = parts.get_mut(1) {
                    redo.skips = again;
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

    /// Whether objects do the only activity of the part about once, for
    /// the single activity base case of IMf.
    ///
    /// Of the objects that pass the part, each either skips it, does the
    /// activity once, or repeats it. Leemans estimates p̂ as the passes
    /// divided by the passes and activities together. It is ½ if all do
    /// the activity exactly once, and the activity is about once if p̂ is
    /// within `ratio` of ½.
    pub(super) fn about_once(&self, ratio: f64) -> bool {
        let entries: u64 = self.starts.iter().sum();
        let again: u64 = self.arcs.iter().map(|&(_, _, n)| n).sum();
        let passes = (entries + self.skips) as f64;
        let activities = (entries + again) as f64;
        (passes / (passes + activities) - 0.5).abs() < ratio
    }

    /// The part without rare behaviour, for the filter of IMf.
    ///
    /// Keeps a start if it is at least `ratio` times the most frequent
    /// start. From each node, keeps an edge and the end if they are at
    /// least `ratio` times the most frequent of the edges and the end of
    /// that node. The most frequent ones always stay.
    pub(super) fn without_rare(&self, ratio: f64) -> Self {
        // The end counts as one of the ways to leave a node.
        let mut highest = self.ends.clone();
        for &(a, _, n) in &self.arcs {
            highest[a] = n.max(highest[a]);
        }
        let frequent = |n: u64, most: u64| n as f64 >= ratio * most as f64;
        let most_starts = self.starts.iter().copied().max().unwrap_or(0);
        Self {
            names: self.names.clone(),
            arcs: self
                .arcs
                .iter()
                .copied()
                .filter(|&(a, _, n)| frequent(n, highest[a]))
                .collect(),
            starts: self
                .starts
                .iter()
                .map(|&n| if frequent(n, most_starts) { n } else { 0 })
                .collect(),
            ends: (self.ends.iter().zip(&highest))
                .map(|(&n, &most)| if frequent(n, most) { n } else { 0 })
                .collect(),
            skips: self.skips,
        }
    }
}
