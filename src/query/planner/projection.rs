//! Choose which endpoint occurrences can share the rest of a traversal.

use super::{Planner, QueryError};
use crate::query::logical::{Endpoint, Op, Retention, Role, end_after_intermediate};
use crate::query::physical::{FollowProjection, Instruction, Projection};

/// Return a key only if counting complete matches could overcount destinations.
pub(super) fn count_key(path: &[Instruction<'_>]) -> Option<Role> {
    use Multiplicity::*;
    enum Multiplicity {
        AtMostOne,
        Unique,
        MayRepeat(Role),
    }

    let mut records = AtMostOne;
    for op in path {
        records = match op {
            // A search deduplicates its own results. Searches from
            // different inputs can still reach the same object.
            Instruction::Reach { to, .. } => match records {
                AtMostOne => Unique,
                _ => MayRepeat(*to),
            },
            // Distinct inputs have disjoint fibres of edge occurrences.
            Instruction::Incident { to, .. } => match records {
                MayRepeat(_) => MayRepeat(*to),
                _ => Unique,
            },
            Instruction::Follow { to, projection, .. } => match (records, projection) {
                (AtMostOne, _) => AtMostOne,
                (_, FollowProjection::KeepAll) => MayRepeat(*to),
                _ => Unique,
            },
            Instruction::Assign { .. } => {
                unreachable!("steps are inlined after counting is planned")
            }
            Instruction::Filter(_)
            | Instruction::Branch(_)
            | Instruction::Begin(_)
            | Instruction::ResetPrevious(_) => continue,
        };
    }
    match records {
        MayRepeat(role) => Some(role),
        AtMostOne | Unique => None,
    }
}

/// A projection producing the next bound record still belongs to the
/// previous tuple. Relative paths also reset their own local sets.
pub(super) fn scope_bindings(program: &mut Vec<Instruction<'_>>, mut end: usize) {
    for instruction in program.iter_mut().rev() {
        if let Instruction::Begin(range) = instruction {
            range.end = end;
            end = range.start;
        }
    }
    // Even an empty range acts as a barrier when choosing the root scan.
    // Once that choice is final, a name alone needs no cursor instruction.
    program.retain(|op| !matches!(op, Instruction::Begin(range) if range.is_empty()));
}

impl<'a> Planner<'a> {
    pub(super) fn allocate_projection(&mut self) -> Projection {
        let slot = Projection(self.projection_count);
        self.projection_count += 1;
        slot
    }

    pub(super) fn projection(&mut self, retention: Retention) -> Option<Projection> {
        match retention {
            Retention::Extend => None,
            Retention::Replace => Some(self.allocate_projection()),
        }
    }

    /// The caller handles the final role, either by testing a cardinality
    /// or by visiting the destinations of a breadth-first expansion.
    pub(super) fn relative_path(
        &mut self,
        ops: &'a [Op],
    ) -> Result<Vec<Instruction<'a>>, QueryError> {
        let mut body = self.compile(ops)?;
        let Some(end) = end_after_intermediate(ops) else {
            return Ok(body);
        };
        // Nested paths own their sets. Only reset slots allocated below.
        let start = self.projection_count;
        let mut previous = None;
        let mut hops = 0;
        let mut last_read = 0;
        for instruction in &mut body {
            let to = match instruction {
                Instruction::Incident { to, .. } | Instruction::Reach { to, .. } => {
                    hops += 1;
                    *to
                }
                // A leading Follow reads a single fixed outer edge.
                Instruction::Follow { to, .. } if hops > 0 => *to,
                _ => continue,
            };
            if to == end {
                break;
            }
            let usage = self.symbols.usage(to);
            // The input and outer bindings are fixed for this path evaluation.
            // Earlier local roles may distinguish two paths to the same
            // endpoint if a later test still reads one of them.
            if let Instruction::Follow {
                projection,
                endpoint,
                ..
            } = instruction
                && last_read <= usage.defined_at
            {
                // Only the first hop visits a single fibre. An object's
                // links are grouped by event and incoming relations by source.
                *projection = if hops == 1
                    && matches!(endpoint, Endpoint::LinkEvent | Endpoint::RelationSource)
                {
                    previous = Some(to);
                    FollowProjection::Consecutive
                } else {
                    FollowProjection::Distinct(self.allocate_projection())
                };
            }
            last_read = last_read.max(usage.last_read);
        }
        // A new predicate evaluation or expanded object starts fresh.
        // Backtracking and batch resumption both continue past this prefix.
        if self.projection_count > start {
            body.insert(0, Instruction::Begin(start..self.projection_count));
        }
        if let Some(role) = previous {
            body.insert(0, Instruction::ResetPrevious(role));
        }
        Ok(body)
    }
}
