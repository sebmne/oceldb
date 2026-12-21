//! The cuts of the Inductive Miner on a graph: independence, `×`, `→`, `∧`
//! and `↺`, tried in this order.
//!
//! A cut must fit each object type that takes part in more than one of its
//! groups; a type in one group only does not constrain it. Independence is
//! the cut that no type constrains: groups that share no type. The other
//! cuts look at the edges of all types together where this is the same:
//! two groups that no edge connects are a choice for every type, and an
//! order of the groups that all edges keep is one for every type.

use rapidhash::RapidHashMap;

use super::part::{Part, Split};
use crate::models::Operator;

/// The first cut that fits the part, with the parts it splits it into.
pub(super) fn find<'a>(part: &Part<'a>) -> Option<(Operator, Vec<Part<'a>>)> {
    independence(part)
        .map(|groups| (Operator::Concurrency, part.split(&groups, Split::Apart)))
        .or_else(|| {
            choice(part).map(|groups| (Operator::Choice, part.split(&groups, Split::Apart)))
        })
        .or_else(|| {
            sequence(part).map(|groups| (Operator::Sequence, part.split(&groups, Split::Sequence)))
        })
        .or_else(|| {
            concurrency(part)
                .map(|groups| (Operator::Concurrency, part.split(&groups, Split::Apart)))
        })
        .or_else(|| looping(part).map(|groups| (Operator::Loop, part.split(&groups, Split::Loop))))
}

/// `∧`: groups that no object type takes part in together. What happens
/// in one says nothing about the other: no object sees both.
fn independence(part: &Part<'_>) -> Option<Vec<usize>> {
    let group = groups(part.names().len(), |a, b| {
        part.flows().any(|f| f.is_here(a) && f.is_here(b))
    });
    at_least_two(group)
}

/// `×`: the groups that no edge connects. As the groups are not
/// independent, a type takes part in more than one of them and its objects
/// choose.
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

/// `∧`: groups whose nodes follow each other both ways for each type that
/// takes part in both, each with a start and an end of each type that takes
/// part in it. Nodes that share no type need no edges between them. If the
/// groups do not fit each type, the groups of all edges together may.
fn concurrency(part: &Part<'_>) -> Option<Vec<usize>> {
    let nodes = part.names().len();
    let typed = groups(nodes, |a, b| {
        part.flows()
            .any(|f| f.is_here(a) && f.is_here(b) && !(f.has_arc(a, b) && f.has_arc(b, a)))
    });
    let fits = |group: &[usize]| {
        let count = group.iter().max().map_or(0, |g| g + 1);
        part.flows().all(|f| {
            (0..count).all(|g| {
                let nodes = (0..nodes).filter(|&n| group[n] == g);
                let mut nodes = nodes.filter(|&n| f.is_here(n)).peekable();
                nodes.peek().is_none() || {
                    let (starts, ends) = nodes.fold((false, false), |(s, e), n| {
                        (s || f.starts_at(n), e || f.ends_at(n))
                    });
                    starts && ends
                }
            })
        })
    };
    if let Some(group) = whole_groups(part, typed)
        && fits(&group)
    {
        return Some(group);
    }
    let all = groups(nodes, |a, b| !(part.has_arc(a, b) && part.has_arc(b, a)));
    whole_groups(part, all)
}

/// The groups that have a start and an end; one without joins the first
/// group with both.
fn whole_groups(part: &Part<'_>, group: Vec<usize>) -> Option<Vec<usize>> {
    let count = group.iter().max().map_or(0, |g| g + 1);
    let mut starts = vec![false; count];
    let mut ends = vec![false; count];
    for (node, &g) in group.iter().enumerate() {
        starts[g] |= part.starts()[node] > 0;
        ends[g] |= part.ends()[node] > 0;
    }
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

/// The group of each node, if two nodes are in a group whenever `joined`
/// holds for them. Groups are numbered in the order of their first node.
fn groups(nodes: usize, mut joined: impl FnMut(usize, usize) -> bool) -> Vec<usize> {
    let mut parent: Vec<usize> = (0..nodes).collect();
    fn root(parent: &mut [usize], mut node: usize) -> usize {
        while parent[node] != node {
            parent[node] = parent[parent[node]];
            node = parent[node];
        }
        node
    }
    for a in 0..nodes {
        for b in a + 1..nodes {
            if joined(a, b) {
                let (ra, rb) = (root(&mut parent, a), root(&mut parent, b));
                parent[ra.max(rb)] = ra.min(rb);
            }
        }
    }
    let mut number = vec![usize::MAX; nodes];
    let mut next = 0;
    (0..nodes)
        .map(|node| {
            let r = root(&mut parent, node);
            if number[r] == usize::MAX {
                number[r] = next;
                next += 1;
            }
            number[r]
        })
        .collect()
}

/// For each node, which nodes a path of at least one arc leads to.
fn reachable(nodes: usize, arcs: &[(usize, usize)]) -> Vec<Vec<bool>> {
    let mut next = vec![Vec::new(); nodes];
    for &(from, to) in arcs {
        next[from].push(to);
    }
    (0..nodes)
        .map(|start| {
            let mut seen = vec![false; nodes];
            let mut todo: Vec<usize> = next[start].clone();
            while let Some(node) = todo.pop() {
                if !std::mem::replace(&mut seen[node], true) {
                    todo.extend(&next[node]);
                }
            }
            seen
        })
        .collect()
}
