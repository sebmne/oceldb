//! Validate the logical plan, resolve its predicates and choose a scan.
//! All rewrites finish before the executor receives the plan.

mod field;
mod predicate;
mod projection;
mod scan;

use self::field::Bindings;
use super::QueryError;
use super::logical::{Op, Plan, Step, Symbols};
use super::physical::{EdgeFilter, ExecutionPlan, FollowProjection, Instruction, Output, Reach};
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
        projection::scope_bindings(&mut program, planner.projection_count);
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

struct Planner<'a> {
    symbols: Symbols<'a>,
    store: &'a Snapshot,
    fields: Bindings<'a>,
    projection_count: usize,
    outputs: Vec<Output<'a>>,
}

impl<'a> Planner<'a> {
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
                            body: self.relative_path(&repeat.body)?,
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
                        projection: self
                            .projection(retention)
                            .map_or(FollowProjection::KeepAll, FollowProjection::Distinct),
                    },
                }),
            }
        }
        Ok(program)
    }
}
