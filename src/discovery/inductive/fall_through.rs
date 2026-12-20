//! What the miner does with a part that no cut fits.

use super::part::Part;

/// The body of `↺(body, τ)`: the part without the edges from its ends back
/// to its starts, if it has such edges. This is the tau loop of the
/// Inductive Miner, on a graph.
pub(super) fn tau_loop<'a>(part: &Part<'a>) -> Option<Part<'a>> {
    let back = |&(a, b, _): &(usize, usize, u64)| part.ends[a] > 0 && part.starts[b] > 0;
    if !part.arcs.iter().any(back) {
        return None;
    }
    let mut body = part.clone();
    body.arcs.retain(|arc| !back(arc));
    Some(body)
}

/// The redo part of `↺(τ, ×(a, b, …))`: every activity on its own, in any
/// order and number.
pub(super) fn flower(part: Part<'_>) -> Part<'_> {
    let nodes = part.names.len();
    Part {
        names: part.names,
        arcs: Vec::new(),
        starts: vec![1; nodes],
        ends: vec![1; nodes],
        skips: 0,
    }
}
