//! Choose which endpoint occurrences can share the rest of a traversal.

use super::{Planner, QueryError};
use crate::query::logical::{Endpoint, Repeat, Retention};
use crate::query::physical::{FollowProjection, Instruction, Projection};

/// A projection producing the next bound record still belongs to the
/// previous tuple. Repeated paths also reset their own local sets.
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
    fn allocate_projection(&mut self) -> Projection {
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

    pub(super) fn repeated_body(
        &mut self,
        repeat: &'a Repeat,
    ) -> Result<Vec<Instruction<'a>>, QueryError> {
        let mut body = self.compile(&repeat.body)?;
        // Nested searches own their sets. Only reset slots allocated below.
        let start = self.projection_count;
        let mut previous = None;
        let mut first_hop = true;
        let mut last_read = 0;
        for instruction in &mut body {
            let to = match instruction {
                Instruction::Incident { to, .. }
                | Instruction::Follow { to, .. }
                | Instruction::Reach { to, .. } => *to,
                _ => continue,
            };
            let usage = self.symbols.usage(to);
            // The input and outer bindings are fixed for this expansion.
            // Earlier local roles may distinguish two paths to the same
            // endpoint if a later test still reads one of them.
            if let Instruction::Follow {
                projection,
                endpoint,
                ..
            } = instruction
                && to != repeat.end
                && last_read <= usage.defined_at
            {
                // Only the first hop visits a single fibre. An object's
                // links are grouped by event and incoming relations by source.
                *projection = if first_hop
                    && matches!(endpoint, Endpoint::LinkEvent | Endpoint::RelationSource)
                {
                    previous = Some(to);
                    FollowProjection::Consecutive
                } else {
                    FollowProjection::Distinct(self.allocate_projection())
                };
            }
            if matches!(
                instruction,
                Instruction::Follow { .. } | Instruction::Reach { .. }
            ) {
                first_hop = false;
            }
            last_read = last_read.max(usage.last_read);
        }
        // The cursor enters here once per expanded object, even when
        // yielding the results of a single expansion takes several batches.
        if self.projection_count > start {
            body.insert(0, Instruction::Begin(start..self.projection_count));
        }
        if let Some(role) = previous {
            body.insert(0, Instruction::ResetPrevious(role));
        }
        Ok(body)
    }
}
