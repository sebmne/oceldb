//! What the miner does with a part that no cut fits.

use super::part::Part;

/// The body of `↺(body, τ)`: the part without the edges from its ends back
/// to its starts, if it has such edges. This is the tau loop of the
/// Inductive Miner, on a graph.
pub(super) fn tau_loop<'a>(part: &Part<'a>) -> Option<Part<'a>> {
    part.without_back_edges()
}

/// The redo part of `↺(τ, ×(a, b, …))`: every activity on its own, in any
/// order and number.
pub(super) fn flower<'a>(part: &Part<'a>) -> Part<'a> {
    part.flower()
}
