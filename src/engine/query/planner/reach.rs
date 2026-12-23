//! Simplify bounded paths after resolving all predicates and output fields.

use super::Planner;
use crate::query::QueryError;
use crate::query::logical::{Repeat, Retention, Role};
use crate::query::physical::{BoundPredicate, FollowProjection, Instruction, Reach};

/// Only a false test on the path itself rules out every match. A test
/// inside a disjunction or a negated predicate has its own scope.
pub(super) fn is_empty(path: &[Instruction<'_>]) -> bool {
    path.iter()
        .any(|op| matches!(op, Instruction::Filter(BoundPredicate::Constant(false))))
}

impl<'a> Planner<'a> {
    pub(super) fn reach(
        &mut self,
        from: Role,
        to: Role,
        repeat: &'a Repeat,
        retention: Retention,
    ) -> Result<Instruction<'a>, QueryError> {
        let mut body = self.relative_path(&repeat.body)?;
        if repeat.max_depth == 0 || is_empty(&body) {
            return Ok(Instruction::Filter(BoundPredicate::Constant(false)));
        }
        self.inline_steps(&mut body);
        // Only a search has a local visited set. A single step still
        // needs a projection even when the start is retained.
        let bound = self.outputs.last().is_some_and(|o| o.role == from);
        let projection = if bound && repeat.max_depth > 1 {
            None
        } else {
            self.projection(retention)
        };
        Ok(Instruction::Reach {
            from,
            to,
            step: Box::new(Reach {
                input: repeat.input,
                body,
                end: repeat.end,
                max_depth: repeat.max_depth,
                projection,
            }),
        })
    }

    /// Keep a step opaque until its parent has chosen a scan, scoped
    /// projections and decided whether complete matches are distinct.
    pub(super) fn inline_steps(&mut self, program: &mut Vec<Instruction<'a>>) {
        if !program
            .iter()
            .any(|op| matches!(op, Instruction::Reach { step, .. } if step.max_depth == 1))
        {
            return;
        }
        let mut flat = Vec::with_capacity(program.len());
        for op in program.drain(..) {
            match op {
                Instruction::Reach { from, to, step } if step.max_depth == 1 => {
                    self.inline_step(&mut flat, from, to, *step);
                }
                _ => flat.push(op),
            }
        }
        *program = flat;
    }

    fn inline_step(
        &mut self,
        program: &mut Vec<Instruction<'a>>,
        from: Role,
        to: Role,
        mut step: Reach<'a>,
    ) {
        let slot = step.projection.unwrap_or_else(|| {
            // A relative step visits each destination once per input.
            let slot = self.allocate_projection();
            program.push(Instruction::Begin(slot.0..slot.0 + 1));
            slot
        });
        // A single hop, including a fused qualifier, needs no local roles
        // for its input or output. Emit the ordinary pair of instructions.
        if let [
            Instruction::Incident { from: start, .. },
            Instruction::Follow {
                to: end,
                projection,
                ..
            },
        ] = step.body.as_mut_slice()
        {
            *start = from;
            *end = to;
            *projection = FollowProjection::Distinct(slot);
            program.extend(step.body);
            return;
        }
        // Filters may read the input and distinguish witnesses for the
        // same endpoint. Project only after the entire step has matched.
        program.push(Instruction::Assign {
            from,
            to: step.input,
            projection: None,
        });
        program.extend(step.body);
        program.push(Instruction::Assign {
            from: step.end,
            to,
            projection: Some(slot),
        });
    }
}
