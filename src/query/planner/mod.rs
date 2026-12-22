//! Validate the logical plan, resolve its predicates and choose a scan.
//! All rewrites finish before the executor receives the plan.

mod field;
mod predicate;
mod scan;

use self::field::Bindings;
use super::QueryError;
use super::logical::{Op, Plan, Retention, Step, Symbols};
use super::physical::{EdgeFilter, ExecutionPlan, Instruction, Output, Projection, Reach};
use crate::store::Snapshot;

pub(super) fn prepare<'a>(
    store: &'a Snapshot,
    plan: &'a Plan,
) -> Result<ExecutionPlan<'a>, QueryError> {
    let (result, sort, symbols) = plan.validate()?;
    let mut planner = Planner {
        symbols,
        store,
        fields: Bindings::default(),
        projection_count: 0,
        outputs: Vec::new(),
    };
    // Resolve every branch before an index lookup can yield an empty input.
    let mut program = planner.compile(&plan.ops)?;
    let scan = scan::choose(store, plan.scan, &mut program);
    if !planner.outputs.is_empty() {
        scope_projections(&mut program, planner.projection_count);
    }
    if planner.outputs.last().is_none_or(|o| o.role != result) {
        planner.outputs.push(Output {
            role: result,
            sort,
            name: None,
            fields: Vec::new(),
        });
    }
    Ok(ExecutionPlan {
        store,
        scan,
        program,
        outputs: planner.outputs,
        role_count: plan.role_count,
        occurrence_ids: plan.occurrence_ids,
        projection_count: planner.projection_count,
    })
}

/// A projection producing the next bound record still belongs to the
/// previous tuple. Nested existence checks allocate no projections.
fn scope_projections(program: &mut Vec<Instruction<'_>>, mut end: usize) {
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

struct Planner<'a> {
    symbols: Symbols<'a>,
    store: &'a Snapshot,
    fields: Bindings<'a>,
    projection_count: usize,
    outputs: Vec<Output<'a>>,
}

impl<'a> Planner<'a> {
    /// Relative paths must keep distinct witnesses even when they reach
    /// the same record. Only main traversals project across inputs.
    fn projection(&mut self, retention: Retention) -> Option<Projection> {
        match retention {
            Retention::Extend => None,
            Retention::Replace => {
                let slot = Projection(self.projection_count);
                self.projection_count += 1;
                Some(slot)
            }
        }
    }

    fn compile(&mut self, ops: &'a [Op]) -> Result<Vec<Instruction<'a>>, QueryError> {
        let mut program = Vec::with_capacity(ops.len());
        for op in ops {
            match *op {
                Op::Bind {
                    role,
                    sort,
                    ref name,
                    ref fields,
                } => {
                    let fields = fields
                        .iter()
                        .map(|field| self.output_field(role, field))
                        .collect::<Result<_, _>>()?;
                    self.outputs.push(Output {
                        role,
                        sort,
                        name: Some(name),
                        fields,
                    });
                    let start = self.projection_count;
                    program.push(Instruction::Begin(start..start));
                }
                Op::Filter(ref predicate) => self.filter(predicate, &mut program)?,
                Op::Navigate {
                    from,
                    ref step,
                    to,
                    retention,
                } => program.push(match *step {
                    Step::Reach(ref repeat) => Instruction::Reach {
                        from,
                        to,
                        step: Box::new(Reach {
                            input: repeat.input,
                            body: self.compile(&repeat.body)?,
                            end: repeat.end,
                            max_depth: repeat.max_depth,
                            // A retained start has exactly one search per tuple.
                            // Its local visited set already deduplicates all results.
                            projection: if self.outputs.last().is_some_and(|o| o.role == from) {
                                None
                            } else {
                                self.projection(retention)
                            },
                        }),
                    },
                    // Fibres of distinct records through one endpoint are disjoint.
                    Step::Reverse(endpoint) => Instruction::Incident {
                        from,
                        endpoint,
                        to,
                        filter: EdgeFilter::Any,
                    },
                    Step::Forward(endpoint) => Instruction::Follow {
                        from,
                        endpoint,
                        to,
                        projection: self.projection(retention),
                    },
                }),
            }
        }
        Ok(program)
    }
}
