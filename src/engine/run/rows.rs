//! Follows a route for many rows at once, each on its own.

use rapidhash::RapidHashSet;

use crate::engine::physical::{Move, Route};
use crate::engine::view::View;

/// Each row together with a record that it leads to, in order.
pub(super) type Pairs = Vec<(u32, u32)>;

/// How many rows are followed at once.
pub(super) const BLOCK: usize = 1024;

/// About how many pairs are in memory for each move. A few rows can lead to
/// millions of records, and are then followed one after the other.
const MOST_PAIRS: usize = 1 << 16;

/// Adds the records that lead to a row, from the outermost to the innermost.
type Load<'l> = &'l dyn Fn(&mut Vec<u32>, u32);

impl<'a> Route<'a> {
    /// Finds the distinct ends for each row. `found` receives them in order,
    /// in parts that never divide a row.
    pub(super) fn follow(
        &self,
        starts: Pairs,
        load: Load<'_>,
        view: View<'a>,
        found: &mut dyn FnMut(Pairs),
    ) {
        self.follow_from(0, starts, load, view, found);
    }

    fn follow_from(
        &self,
        first: usize,
        mut pairs: Pairs,
        load: Load<'_>,
        view: View<'a>,
        found: &mut dyn FnMut(Pairs),
    ) {
        for (i, step) in self.moves.iter().enumerate().skip(first) {
            if step.count(&pairs, view) > MOST_PAIRS
                && let Some(middle) = middle(&pairs)
            {
                let rest = pairs.split_off(middle);
                self.follow_from(i, pairs, load, view, found);
                return self.follow_from(i, rest, load, view, found);
            }
            pairs = step.follow(pairs, load, view);
        }
        found(pairs);
    }

    /// What 1 to `max` repetitions of the route reach from any of these.
    pub(super) fn repeated(
        &self,
        mut level: Vec<u32>,
        max: usize,
        outer: &[u32],
        view: View<'a>,
    ) -> Vec<u32> {
        let (mut found, mut seen) = (Vec::new(), RapidHashSet::default());
        for _ in 0..max {
            let mut next = Vec::new();
            for block in level.chunks(BLOCK) {
                let load = |inner: &mut Vec<u32>, row: u32| {
                    inner.extend(outer);
                    inner.push(block[row as usize]);
                };
                let starts = (0..).zip(block.iter().copied()).collect();
                self.follow(starts, &load, view, &mut |pairs| {
                    next.extend(
                        pairs
                            .into_iter()
                            .map(|(_, y)| y)
                            .filter(|&y| seen.insert(y)),
                    );
                });
            }
            if next.is_empty() {
                break;
            }
            found.extend(&next);
            level = next;
        }
        found
    }
}

/// Where to divide the pairs in two, unless all belong to one row.
fn middle(pairs: &Pairs) -> Option<usize> {
    let (row, _) = pairs[pairs.len() / 2];
    let before = pairs.partition_point(|&(other, _)| other < row);
    let after = pairs.partition_point(|&(other, _)| other <= row);
    [before, after]
        .into_iter()
        .find(|&at| 0 < at && at < pairs.len())
}

impl<'a> Move<'a> {
    /// At most how many pairs this move leads to, if this is easy to know.
    fn count(&self, pairs: &Pairs, view: View<'a>) -> usize {
        match self {
            Self::Out(end) | Self::Hop(end, _) => {
                let links = view.groups(*end);
                pairs.iter().map(|&(_, x)| links.places(x).len()).sum()
            }
            Self::To(_) | Self::Keep(_) | Self::Repeat(..) => pairs.len(),
        }
    }

    /// The distinct records after this move, for each row.
    fn follow(&self, mut pairs: Pairs, load: Load<'_>, view: View<'a>) -> Pairs {
        let mut next = Pairs::new();
        let mut env = Vec::new();
        match self {
            Self::Keep(condition) => {
                let is_open = condition.is_open();
                pairs.retain(|&(row, x)| {
                    env.clear();
                    if is_open {
                        load(&mut env, row);
                    }
                    condition.on(x, &mut env, view)
                });
                return pairs;
            }
            Self::To(end) => {
                let ends = view.ends(*end);
                next.extend(pairs.iter().map(|&(row, l)| (row, ends[l as usize])));
            }
            Self::Hop(from, bounds) if bounds.is_empty() && view.left.is_none() => {
                let links = view.groups(*from);
                for &(row, x) in &pairs {
                    let ends = links.others(links.places(x));
                    next.extend(ends.iter().map(|&y| (row, y)));
                }
            }
            _ => {
                for &(row, x) in &pairs {
                    env.clear();
                    load(&mut env, row);
                    self.next(x, &mut env, view, |y, _| {
                        next.push((row, y));
                        false
                    });
                }
            }
        }
        if !next.is_sorted_by(|a, b| a < b) {
            next.sort_unstable();
            next.dedup();
        }
        next
    }
}

/// Continues rows along the remaining routes, a block at a time. There is one
/// list for each record of a row.
pub(in crate::engine) fn join<'a>(
    routes: &[Route<'a>],
    rows: Vec<Vec<u32>>,
    view: View<'a>,
    found: &mut [Vec<u32>],
) {
    let Some((route, rest)) = routes.split_first() else {
        for (found, mut rows) in found.iter_mut().zip(rows) {
            match found.is_empty() {
                true => *found = rows,
                false => found.append(&mut rows),
            }
        }
        return;
    };
    let last = rows.last().expect("a row has a record");
    let load = |env: &mut Vec<u32>, row: u32| env.extend(rows.iter().map(|x| x[row as usize]));
    for start in (0..last.len()).step_by(BLOCK) {
        let block = start..last.len().min(start + BLOCK);
        let starts = block.map(|row| (row as u32, last[row])).collect();
        route.follow(starts, &load, view, &mut |pairs| {
            let column = |rows: &Vec<u32>| -> Vec<u32> {
                pairs.iter().map(|&(row, _)| rows[row as usize]).collect()
            };
            let mut next: Vec<_> = rows.iter().map(column).collect();
            next.push(pairs.iter().map(|&(_, x)| x).collect());
            join(rest, next, view, found);
        });
    }
}
