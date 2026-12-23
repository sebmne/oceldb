//! Choose the root and move indexable restrictions into the scan.
//! Only the planner can remove instructions from the program.

use crate::query::logical::expr::{Cardinality, Comparison, Property};
use crate::query::logical::{Endpoint, Role, Scan};
use crate::query::physical::{BoundPredicate, Instruction, Operand, RootScan, Source, TimeBound};
use crate::store::Snapshot;

pub(super) fn choose(store: &Snapshot, scan: Scan, program: &mut Vec<Instruction<'_>>) -> RootScan {
    let root = |scan| match scan {
        Scan::Events(r) | Scan::Objects(r) => r,
    };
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
    let index = take_index(role, program);
    use BoundPredicate::{Activity, Id, OType};
    let source = match (scan, index) {
        (Scan::Events(_), Some(Id(_, id))) => Source::Event(store.event(id)),
        (Scan::Objects(_), Some(Id(_, id))) => Source::Object(store.object(id)),
        (Scan::Events(_), index) => {
            let activity = match index {
                Some(Activity(_, key)) => Some(key),
                None => None,
                _ => unreachable!("validated event scan"),
            };
            Source::Events {
                activity,
                bounds: take_bounds(role, program),
            }
        }
        (Scan::Objects(_), Some(OType(_, key))) => Source::Objects(Some(key)),
        (Scan::Objects(_), None) => Source::Objects(None),
        _ => unreachable!("validated object scan"),
    };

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

/// An ID selects at most one record. Otherwise start at the first
/// indexed declaration before the first navigation step.
fn take_index<'a>(root: Role, program: &mut Vec<Instruction<'a>>) -> Option<BoundPredicate<'a>> {
    let mut index = None;
    for (i, op) in program.iter().enumerate() {
        let test = match op {
            Instruction::Begin(_) | Instruction::Branch(_) | Instruction::ResetPrevious(_) => {
                continue;
            }
            Instruction::Filter(test) => test,
            Instruction::Incident { .. }
            | Instruction::Follow { .. }
            | Instruction::Assign { .. }
            | Instruction::Reach { .. } => break,
        };
        match test {
            BoundPredicate::Id(r, _) if *r == root => {
                index = Some(i);
                break;
            }
            BoundPredicate::Activity(r, _) | BoundPredicate::OType(r, _) if *r == root => {
                index.get_or_insert(i);
            }
            _ => {}
        }
    }
    let Instruction::Filter(test) = program.remove(index?) else {
        unreachable!("only a filter can select an index")
    };
    Some(test)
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
