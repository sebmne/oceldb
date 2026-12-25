//! Rules that rewrite the plan without changing the result.

use super::{Step, Test};
use crate::expr::language::Connective;

/// Makes the parts of `and` conditions of their own.
pub(super) fn split_and<'a>(test: Test<'a>, tests: &mut Vec<Test<'a>>) {
    match test {
        Test::Combine(Connective::And, parts) => {
            parts.into_iter().for_each(|part| split_and(part, tests));
        }
        test => tests.push(test),
    }
}

/// Conditions that only look at the record come before those that follow a
/// path, and those that read no other record before those that do.
pub(super) fn cheap_first(steps: &mut [Step<'_>]) {
    let is_keep = |step: &Step<'_>| matches!(step, Step::Keep(_));
    for conditions in steps.chunk_by_mut(|a, b| is_keep(a) && is_keep(b)) {
        conditions.sort_by_key(|step| match step {
            Step::Keep(test) => (is_costly(test), test.reads() > 1),
            _ => (false, false),
        });
    }
}

/// Whether a condition needs more than a look at the record.
fn is_costly(test: &Test<'_>) -> bool {
    match test {
        Test::Compare(_) => false,
        Test::Any(..) | Test::Count { .. } => true,
        Test::Next(trace, test) => !trace.is_empty() || is_costly(test),
        Test::Combine(_, parts) => parts.iter().any(is_costly),
        Test::Not(test) => is_costly(test),
    }
}
