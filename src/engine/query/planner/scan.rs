//! Choose the root and move indexable restrictions into the scan.
//! Only the planner can remove instructions from the program.

use super::ids;
use crate::query::logical::expr::{Cardinality, Comparison, Property};
use crate::query::logical::{Endpoint, Role, Scan};
use crate::query::physical::{BoundPredicate, Instruction, Operand, RootScan, Source, TimeBound};
use crate::store::Snapshot;

pub(super) fn choose(store: &Snapshot, scan: Scan, program: &mut Vec<Instruction<'_>>) -> RootScan {
    if super::reach::is_empty(program) {
        program.clear();
        return RootScan {
            role: root(scan),
            source: Source::Empty,
            edge_count: None,
        };
    }
    let scan = start_at_id(scan, program);
    let role = root(scan);
    let source = take_source(store, scan, program);

    // A point lookup supplies at most one start. Its local visited set
    // already deduplicates all destinations of a search from this role.
    if matches!(source, Source::Object(_)) {
        for op in program.iter_mut() {
            if let Instruction::Reach { from, step, .. } = op
                && *from == role
                && step.max_depth > 1
            {
                step.projection = None;
                break;
            }
        }
    }

    // Test a fibre before opening the cursor for a candidate.
    let edge_count = match program.first() {
        Some(Instruction::Filter(BoundPredicate::EdgeCount(r, count))) if *r == role => {
            let edge = *count;
            program.remove(0);
            Some(edge)
        }
        _ => None,
    };
    RootScan {
        role,
        source,
        edge_count,
    }
}

fn root(scan: Scan) -> Role {
    match scan {
        Scan::Events(r) | Scan::Objects(r) => r,
    }
}

fn take_source(store: &Snapshot, scan: Scan, program: &mut Vec<Instruction<'_>>) -> Source {
    use BoundPredicate::{Activity, Id, IdIn, OType};
    use Instruction::{Branch, Filter};
    match (scan, take_index(root(scan), program)) {
        (Scan::Events(_), Some(Filter(Id(_, id)))) => Source::Event(store.event(id)),
        (Scan::Objects(_), Some(Filter(Id(_, id)))) => Source::Object(store.object(id)),
        (_, Some(Filter(IdIn(_, keys)))) => ids::source(store, scan, keys),
        (_, Some(Branch(tests))) => ids::disjunction_source(store, scan, tests),
        (Scan::Events(role), Some(Filter(Activity(_, key)))) => Source::Events {
            activity: Some(key),
            bounds: take_bounds(role, program),
        },
        (Scan::Events(role), None) => Source::Events {
            activity: None,
            bounds: take_bounds(role, program),
        },
        (Scan::Objects(_), Some(Filter(OType(_, key)))) => Source::Objects(Some(key)),
        (Scan::Objects(_), None) => Source::Objects(None),
        _ => unreachable!("index matches the validated root sort"),
    }
}

/// Prefer a point lookup, then a literal ID list, then a declaration.
/// Only remove the chosen restriction and never cross a navigation step.
fn take_index<'a>(root: Role, program: &mut Vec<Instruction<'a>>) -> Option<Instruction<'a>> {
    use BoundPredicate::{Activity, Id, IdIn, OType};
    let mut list = None;
    let mut declaration = None;
    for (i, op) in program.iter().enumerate() {
        match op {
            Instruction::Filter(Id(r, _)) if *r == root => return Some(program.remove(i)),
            Instruction::Filter(IdIn(r, _)) if *r == root => {
                list.get_or_insert(i);
            }
            Instruction::Branch(tests) if list.is_none() && ids::is_disjunction(root, tests) => {
                list = Some(i);
            }
            Instruction::Filter(Activity(r, _) | OType(r, _)) if *r == root => {
                declaration.get_or_insert(i);
            }
            Instruction::Begin(_)
            | Instruction::ResetPrevious(_)
            | Instruction::Branch(_)
            | Instruction::Filter(_) => {}
            Instruction::Incident { .. }
            | Instruction::Follow { .. }
            | Instruction::Assign { .. }
            | Instruction::Reach { .. } => break,
        }
    }
    Some(program.remove(list.or(declaration)?))
}

/// Keep comparisons against another role and predicates inside OR or NOT
/// in the program. Only literal bounds on the root limit the event scan.
fn take_bounds(root: Role, program: &mut Vec<Instruction<'_>>) -> Vec<TimeBound> {
    use crate::Value::Time;
    use Comparison::{Eq, Le, Lt};
    use Operand::{Literal, Property as Prop};
    use TimeBound::*;

    let mut bounds = Vec::new();
    program.retain(|op| {
        let Instruction::Filter(BoundPredicate::Compare(left, cmp, right)) = op else {
            return true;
        };
        bounds.push(match (left, cmp, right) {
            (Prop(r, Property::Time), Lt, Literal(Time(t))) if *r == root => {
                Before(t.as_unix_micros())
            }
            (Prop(r, Property::Time), Le, Literal(Time(t))) if *r == root => {
                Through(t.as_unix_micros())
            }
            (Literal(Time(t)), Lt, Prop(r, Property::Time)) if *r == root => {
                After(t.as_unix_micros())
            }
            (Literal(Time(t)), Le, Prop(r, Property::Time)) if *r == root => {
                From(t.as_unix_micros())
            }
            (Prop(r, Property::Time), Eq, Literal(Time(t)))
            | (Literal(Time(t)), Eq, Prop(r, Property::Time))
                if *r == root =>
            {
                At(t.as_unix_micros())
            }
            _ => return true,
        });
        false
    });
    bounds
}

/// At a literal ID the outer traversal contains at most one record.
/// Start there and test reachability backwards. The suffix sees exactly
/// the same zero or one inputs, so its encounter order stays unchanged.
/// A retained prefix can yield many tuples for one ID. Reversing past
/// its first binding would collapse those tuples into a single witness.
fn start_at_id(scan: Scan, program: &mut Vec<Instruction<'_>>) -> Scan {
    let Some(id) = program
        .iter()
        .position(|op| matches!(op, Instruction::Filter(BoundPredicate::Id(..))))
    else {
        return scan;
    };
    // Reversing a repeated path would also require reversing its body.
    if program[..id]
        .iter()
        .any(|op| matches!(op, Instruction::Reach { .. }))
    {
        return scan;
    }
    // A later edge step can read a retained ID. In that case take_index
    // would stop at the edge and the reversed scan could visit many roots.
    let Some(end) = program[..id].iter().rposition(|op| {
        matches!(
            op,
            Instruction::Follow { .. } | Instruction::Incident { .. }
        )
    }) else {
        return scan;
    };
    let Instruction::Follow { endpoint, to, .. } = program[end] else {
        return scan;
    };
    // Naming this destination is harmless. A binding before it would
    // be lost when we replace the prefix with a single existence test.
    if program[..end]
        .iter()
        .any(|op| matches!(op, Instruction::Begin(_)))
        || !matches!(program[id], Instruction::Filter(BoundPredicate::Id(role, _)) if role == to)
    {
        return scan;
    }
    let start = match endpoint {
        Endpoint::LinkEvent => Scan::Events(to),
        Endpoint::LinkObject | Endpoint::RelationSource | Endpoint::RelationTarget => {
            Scan::Objects(to)
        }
    };

    let mut prefix: Vec<_> = program.drain(..=end).collect();
    reverse(&mut prefix);
    program.insert(
        0,
        Instruction::Filter(BoundPredicate::cardinality(prefix, Cardinality::EXISTS)),
    );
    start
}

/// Each complete hop has one fibre, one endpoint and any intervening
/// filters. Reverse the hop as a unit so the edge keeps its qualifier
/// restriction and the new destination gets the same projection slot.
fn reverse(prefix: &mut [Instruction<'_>]) {
    let mut steps = prefix.iter_mut().filter(|op| {
        matches!(
            op,
            Instruction::Incident { .. } | Instruction::Follow { .. }
        )
    });
    while let Some(open) = steps.next() {
        let close = steps.next().expect("a prefix ends at an endpoint");
        let Instruction::Incident {
            from,
            endpoint: entry,
            to: edge,
            filter,
        } = *open
        else {
            unreachable!("a hop starts at a fibre")
        };
        let Instruction::Follow {
            endpoint: exit,
            to,
            projection,
            ..
        } = *close
        else {
            unreachable!("a hop ends at an endpoint")
        };
        *open = Instruction::Follow {
            from: edge,
            endpoint: entry,
            to: from,
            projection,
        };
        *close = Instruction::Incident {
            from: to,
            endpoint: exit,
            to: edge,
            filter,
        };
    }
    prefix.reverse();
}
