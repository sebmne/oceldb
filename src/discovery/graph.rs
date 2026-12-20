//! Algorithms on weighted graphs whose nodes are positions.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

/// An edge between two nodes, given by their positions, and its weight.
pub(crate) type Arc = (usize, usize, u64);

/// The positions of arcs that form a strongest path to every node that can
/// be reached.
///
/// A path enters the graph at a node with the strength in `entries` and is as
/// strong as its weakest part. Among equally strong paths, heavier arcs are
/// preferred. This is Dijkstra's algorithm with the minimum in place of the
/// sum.
pub(crate) fn strongest(entries: &[u64], arcs: &[Arc]) -> Vec<usize> {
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

/// The group of each node, if two nodes are in a group whenever `joined`
/// holds for them. Groups are numbered in the order of their first node.
pub(crate) fn groups(nodes: usize, mut joined: impl FnMut(usize, usize) -> bool) -> Vec<usize> {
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
pub(crate) fn reachable(nodes: usize, arcs: &[(usize, usize)]) -> Vec<Vec<bool>> {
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
