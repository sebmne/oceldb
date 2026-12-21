//! The cuts of the Inductive Miner on a graph: `×`, `→`, `∧` and `↺`, tried
//! in this order.

use rapidhash::RapidHashMap;

use super::part::{Part, Split};
use crate::discovery::graph::{groups, reachable};
use crate::models::Operator;

/// The first cut that fits the part, with the parts it splits it into.
pub(super) fn find<'a>(part: &Part<'a>) -> Option<(Operator, Vec<Part<'a>>)> {
    choice(part)
        .map(|groups| (Operator::Choice, part.split(&groups, Split::Apart)))
        .or_else(|| {
            sequence(part).map(|groups| (Operator::Sequence, part.split(&groups, Split::Sequence)))
        })
        .or_else(|| {
            concurrency(part)
                .map(|groups| (Operator::Concurrency, part.split(&groups, Split::Apart)))
        })
        .or_else(|| looping(part).map(|groups| (Operator::Loop, part.split(&groups, Split::Loop))))
}

/// `×`: the groups that no edge connects.
fn choice(part: &Part<'_>) -> Option<Vec<usize>> {
    let group = groups(part.names().len(), |a, b| {
        part.has_arc(a, b) || part.has_arc(b, a)
    });
    at_least_two(group)
}

/// `→`: groups that each come after the groups before. Two nodes are in one
/// group if each can reach the other, or neither can.
fn sequence(part: &Part<'_>) -> Option<Vec<usize>> {
    let nodes = part.names().len();
    let pairs: Vec<_> = part.arcs().iter().map(|&(a, b, _)| (a, b)).collect();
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
        starts_here[g] |= part.starts()[node] > 0;
        ends_here[g] |= part.ends()[node] > 0;
    }
    for &(a, b, _) in part.arcs() {
        from[group[b]] = from[group[b]].min(group[a]);
        to[group[a]] = to[group[a]].max(group[b]);
    }
    let reaches_back = |g: usize, p: usize| starts_here[g] || from[g] < p;
    let reaches_on = |g: usize, p: usize| ends_here[g] || to[g] > p;
    let skippable = |p: usize| {
        let jump = part
            .arcs()
            .iter()
            .any(|&(a, b, _)| group[a] < p && group[b] > p);
        let late = (0..group.len()).any(|n| part.starts()[n] > 0 && group[n] > p);
        let early = (0..group.len()).any(|n| part.ends()[n] > 0 && group[n] < p);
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
    let nodes = part.names().len();
    let group = groups(nodes, |a, b| !(part.has_arc(a, b) && part.has_arc(b, a)));
    let count = group.iter().max().map_or(0, |g| g + 1);
    let mut starts = vec![false; count];
    let mut ends = vec![false; count];
    for node in 0..nodes {
        starts[group[node]] |= part.starts()[node] > 0;
        ends[group[node]] |= part.ends()[node] > 0;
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
    let nodes = part.names().len();
    let edge = |a: usize| part.starts()[a] > 0 || part.ends()[a] > 0;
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
    let is_start = |a: usize| part.starts()[a] > 0;
    let is_end = |a: usize| part.ends()[a] > 0;
    let starts: Vec<usize> = (0..nodes).filter(|&a| is_start(a)).collect();
    let ends: Vec<usize> = (0..nodes).filter(|&a| is_end(a)).collect();
    for &(a, b, _) in part.arcs() {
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
